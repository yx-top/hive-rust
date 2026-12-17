//! Client identity is derived from the validated TLS leaf certificate.
//! Neither the transport username nor a SQL session property grants privileges.
use crate::{Args, Service};
use anyhow::{Context, Result, bail, ensure};
use hive_sql::Statement;
use hive_thrift::{Fields, Value};
use rustls::{
    RootCertStore, ServerConfig, ServerConnection, StreamOwned,
    pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
    server::WebPkiClientVerifier,
};
use serde::{
    Deserialize, Deserializer,
    de::{self, MapAccess, Visitor},
};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, fmt, fs, sync::Arc};

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
enum Role {
    Reader,
    Writer,
    Admin,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Principal {
    pub name: String,
    role: Role,
    #[serde(default, deserialize_with = "crate::grants::parse")]
    pub grants: Option<crate::grants::Grants>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Policy {
    #[serde(deserialize_with = "unique_clients")]
    clients: BTreeMap<String, Principal>,
}

fn unique_clients<'de, D: Deserializer<'de>>(
    d: D,
) -> Result<BTreeMap<String, Principal>, D::Error> {
    struct Clients;
    impl<'de> Visitor<'de> for Clients {
        type Value = BTreeMap<String, Principal>;
        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a map of unique certificate fingerprints to principals")
        }
        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
            let mut values = BTreeMap::new();
            while let Some((key, value)) = map.next_entry::<String, Principal>()? {
                if key.len() != 64
                    || !key
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                {
                    return Err(de::Error::custom(
                        "expected a lowercase SHA-256 certificate fingerprint",
                    ));
                }
                if value.name.is_empty()
                    || value.name.len() > 128
                    || !value
                        .name
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"_.@-".contains(&b))
                {
                    return Err(de::Error::custom("invalid principal name"));
                }
                if values.insert(key, value).is_some() {
                    return Err(de::Error::custom("duplicate certificate fingerprint"));
                }
            }
            if values.is_empty() {
                return Err(de::Error::custom("empty access policy"));
            }
            Ok(values)
        }
    }
    d.deserialize_map(Clients)
}

pub struct Security {
    config: Arc<ServerConfig>,
    policy: Policy,
}

impl Security {
    pub fn load(args: &Args) -> Result<Option<Self>> {
        let (cert, key, ca, policy) = match (
            &args.tls_cert,
            &args.tls_key,
            &args.client_ca,
            &args.access_policy,
        ) {
            (None, None, None, None) => return Ok(None),
            (Some(c), Some(k), Some(a), Some(p)) => (c, k, a, p),
            _ => bail!(
                "mTLS requires --tls-cert, --tls-key, --client-ca and --access-policy together"
            ),
        };
        let policy = serde_json::from_slice(&fs::read(policy).context("read access policy")?)
            .context("invalid access policy")?;
        let certificates = CertificateDer::pem_file_iter(cert)?.collect::<Result<Vec<_>, _>>()?;
        let key = PrivateKeyDer::from_pem_file(key).context("read PEM private key")?;
        let mut roots = RootCertStore::empty();
        for item in CertificateDer::pem_file_iter(ca)? {
            roots.add(item?)?;
        }
        // Keep a single explicitly configured TLS backend on GNU Windows and
        // Linux. ring negotiates classical key exchange, without hybrid PQ.
        #[allow(
            deprecated,
            reason = "rustls 0.23 marks the non-PQ ring provider deprecated"
        )]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let verifier =
            WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider.clone())
                .build()?;
        let mut config = ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()?
            .with_client_cert_verifier(verifier)
            .with_single_cert(certificates, key)?;
        // Always require a fresh chain and proof of key possession.
        config.session_storage = Arc::new(rustls::server::NoServerSessionStorage {});
        config.send_tls13_tickets = 0;
        Ok(Some(Self {
            config: Arc::new(config),
            policy,
        }))
    }

    pub fn accept<'a>(
        &self,
        mut socket: &'a crate::socket::Socket,
    ) -> Result<(
        StreamOwned<ServerConnection, &'a crate::socket::Socket>,
        &Principal,
    )> {
        let mut conn = ServerConnection::new(self.config.clone())?;
        while conn.is_handshaking() {
            conn.complete_io(&mut socket)?;
        }
        let cert = conn
            .peer_certificates()
            .and_then(|chain| chain.first())
            .context("client certificate required")?;
        let key = format!("{:x}", Sha256::digest(cert.as_ref()));
        let principal = self
            .policy
            .clients
            .get(&key)
            .context("unknown client certificate")?;
        Ok((StreamOwned::new(conn, socket), principal))
    }
}

fn read_only(statement: &Statement) -> bool {
    match statement {
        Statement::Union { left, right, .. } => read_only(left) && read_only(right),
        Statement::With { bindings, query } => {
            bindings.iter().all(|(_, stmt)| read_only(stmt)) && read_only(query)
        }
        Statement::Select { derived, .. } => derived.as_ref().is_none_or(|query| read_only(query)),
        Statement::StartTransaction { .. }
        | Statement::Commit
        | Statement::Rollback
        | Statement::Constants(_)
        | Statement::Expressions(_)
        | Statement::Use(_)
        | Statement::Describe(_)
        | Statement::ShowTables { .. }
        | Statement::ShowDatabases
        | Statement::ShowPartitions(_) => true,
        _ => false,
    }
}

impl Principal {
    pub fn authorize(&self, service: Service, method: &str, args: &Fields) -> Result<()> {
        if matches!(service, Service::Metastore) {
            ensure!(
                self.grants.is_none(),
                "restricted identities require scoped HS2 SQL"
            );
            ensure!(
                self.role == Role::Admin || !crate::hms::mutates(method),
                "metastore mutation requires admin"
            );
            return Ok(());
        }
        if method == "OpenSession" {
            let request = args.get(&1).context("missing request")?.fields()?;
            if let Some(user) = request.get(&2) {
                ensure!(
                    user.as_str()? == self.name,
                    "username must match authenticated principal"
                );
            }
        }
        if method != "ExecuteStatement" || self.role == Role::Admin {
            return Ok(());
        }
        let request = args.get(&1).context("missing request")?.fields()?;
        let sql = request.get(&2).context("missing SQL")?.as_str()?;
        ensure!(sql.len() <= 1024 * 1024, "statement exceeds 1 MiB");
        let statements = hive_sql::parse(sql)?;
        let [statement] = statements.as_slice() else {
            bail!("expected one statement")
        };
        let write = matches!(
            statement,
            Statement::Insert { .. }
                | Statement::InsertSelect { .. }
                | Statement::DynamicInsert { .. }
        );
        ensure!(
            read_only(statement) || (self.role == Role::Writer && write),
            "permission denied"
        );
        Ok(())
    }
}

pub fn denied(method: &str) -> Fields {
    let status = Value::Struct(Fields::from([
        (1, Value::I32(3)),
        (3, Value::string("42501")),
        (5, Value::string("permission denied")),
    ]));
    let mut response = Fields::from([(1, status)]);
    if method == "OpenSession" {
        response.insert(2, Value::I32(10));
    }
    Fields::from([(0, Value::Struct(response))])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn authorization_uses_the_ast_and_rejects_hidden_writes() {
        for role in [Role::Reader, Role::Writer] {
            let user = Principal {
                grants: None,
                name: "alice".into(),
                role,
            };
            let allowed = |sql: &str| {
                user.authorize(
                    Service::Hiveserver2,
                    "ExecuteStatement",
                    &Fields::from([(1, Value::Struct(Fields::from([(2, Value::string(sql))])))]),
                )
                .is_ok()
            };
            assert!(allowed("/* insert */ SELECT 'DROP TABLE t'"));
            assert!(allowed("SELECT a FROM (SELECT 1 AS a) t"));
            assert!(!allowed("SELECT 1; DROP TABLE t"));
            assert!(!allowed(
                "CREATE EXTERNAL TABLE x (a STRING) LOCATION '/tmp'"
            ));
            assert_eq!(allowed("INSERT INTO t VALUES (1)"), role == Role::Writer);
            assert!(!allowed("TRUNCATE TABLE t"));
            assert!(
                user.authorize(Service::Metastore, "create_database", &Fields::new())
                    .is_err()
            );
        }
    }

    #[test]
    fn policy_rejects_ambiguous_fingerprints_and_roles() {
        let key = "a".repeat(64);
        let entry = format!(r#""{key}":{{"name":"alice","role":"reader"}}"#);
        for contents in [
            String::new(),
            format!("{entry},{entry}"),
            entry.replace("reader", "root"),
            entry.replace(&key, "ab"),
        ] {
            assert!(
                serde_json::from_str::<Policy>(&format!("{{\"clients\":{{{contents}}}}}")).is_err()
            );
        }
    }
}
