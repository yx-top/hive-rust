use crate::Service;
use anyhow::{Context, Result, ensure};
use hive_thrift::Fields;
use serde_json::json;
use std::{
    fs::{File, OpenOptions},
    io::{self, BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpStream},
    path::Path,
    sync::{
        Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

/// Only allow a separate regular file outside the managed warehouse. Compare
/// existing files by identity as canonical paths alone miss hard links.
pub fn validate_audit_path(args: &crate::Args) -> Result<()> {
    let Some(path) = &args.audit_log else {
        return Ok(());
    };
    let path = std::path::absolute(path)?;
    let parent = path
        .parent()
        .context("missing audit directory")?
        .canonicalize()?;
    ensure!(
        !parent.starts_with(args.warehouse.canonicalize()?),
        "audit log cannot be inside warehouse"
    );
    let resolved = parent.join(path.file_name().context("missing audit filename")?);
    let mut journal = args.metastore.as_os_str().to_owned();
    journal.push(".managed-journal.json");
    let mut lock = args.metastore.as_os_str().to_owned();
    lock.push(".lock");
    let journal = Path::new(&journal);
    let reserved = journal
        .parent()
        .context("missing catalog directory")?
        .canonicalize()?
        .join(journal.file_name().context("missing catalog filename")?);
    ensure!(
        resolved != reserved,
        "audit log cannot be the recovery journal"
    );
    #[cfg(windows)]
    ensure!(
        !resolved
            .to_string_lossy()
            .eq_ignore_ascii_case(&reserved.to_string_lossy()),
        "audit log cannot be the recovery journal"
    );
    let exists = match path.symlink_metadata() {
        Err(e) if e.kind() == io::ErrorKind::NotFound => false,
        Err(e) => return Err(e.into()),
        Ok(meta) => {
            ensure!(meta.is_file(), "audit log must be a regular file");
            true
        }
    };
    let db_secret = std::env::var_os("HIVE_METASTORE_DB_URL_FILE").map(std::path::PathBuf::from);
    for protected in [
        Some(args.metastore.as_path()),
        Some(Path::new(&lock)),
        Some(journal),
        args.tls_key.as_deref(),
        args.tls_cert.as_deref(),
        args.client_ca.as_deref(),
        args.access_policy.as_deref(),
        db_secret.as_deref(),
    ]
    .into_iter()
    .flatten()
    {
        let protected = std::path::absolute(protected)?;
        let protected_resolved = protected
            .parent()
            .context("missing protected file directory")?
            .canonicalize()?
            .join(
                protected
                    .file_name()
                    .context("missing protected filename")?,
            );
        ensure!(
            resolved != protected_resolved,
            "audit log aliases protected file"
        );
        #[cfg(windows)]
        ensure!(
            !resolved
                .to_string_lossy()
                .eq_ignore_ascii_case(&protected_resolved.to_string_lossy()),
            "audit log aliases protected file"
        );
        if exists && protected.exists() {
            ensure!(
                !same_file::is_same_file(&path, &protected)?,
                "audit log aliases protected file"
            );
        }
    }
    Ok(())
}

fn audit_method(name: &str) -> &str {
    if crate::hms::supports(name)
        || matches!(
            name,
            "OpenSession"
                | "CloseSession"
                | "ExecuteStatement"
                | "GetCatalogs"
                | "GetSchemas"
                | "GetTables"
                | "GetColumns"
                | "GetTableTypes"
                | "GetTypeInfo"
                | "GetOperationStatus"
                | "GetResultSetMetadata"
                | "FetchResults"
                | "CloseOperation"
                | "CancelOperation"
                | "GetInfo"
                | "SetClientInfo"
        )
    {
        name
    } else {
        "unknown"
    }
}

#[derive(Default)]
pub struct Monitor {
    pub draining: AtomicBool,
    pub accepted: AtomicU64,
    pub active: AtomicU64,
    pub rejected: AtomicU64,
    pub auth_failed: AtomicU64,
    pub transport_errors: AtomicU64,
    pub panics: AtomicU64,
    requests: AtomicU64,
    errors: AtomicU64,
    denied: AtomicU64,
    duration_us: AtomicU64,
    audit_errors: AtomicU64,
    file: Option<Mutex<File>>,
}

pub fn succeeded(service: Service, response: &Result<Fields>) -> bool {
    let Ok(fields) = response else { return false };
    match service {
        Service::Metastore => fields.is_empty() || fields.contains_key(&0),
        Service::Hiveserver2 => {
            let code = fields
                .get(&0)
                .and_then(|v| v.fields().ok())
                .and_then(|s| s.get(&1))
                .and_then(|v| v.fields().ok())
                .and_then(|s| s.get(&1))
                .and_then(|v| v.as_i32().ok());
            matches!(code, Some(0 | 1))
        }
    }
}

impl Monitor {
    pub fn new(path: Option<&Path>) -> Result<Self> {
        let file = if let Some(path) = path {
            let mut options = OpenOptions::new();
            options.create(true).append(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o600);
            }
            Some(Mutex::new(options.open(path).context("open audit log")?))
        } else {
            None
        };
        Ok(Self {
            file,
            ..Default::default()
        })
    }

    pub fn record(
        &self,
        peer: SocketAddr,
        principal: &str,
        method: &str,
        start: Instant,
        ok: bool,
        denied: bool,
    ) {
        let micros = start.elapsed().as_micros() as u64;
        self.requests.fetch_add(1, Relaxed);
        self.duration_us.fetch_add(micros, Relaxed);
        if !ok {
            self.errors.fetch_add(1, Relaxed);
        }
        if denied {
            self.denied.fetch_add(1, Relaxed);
        }
        if let Some(file) = &self.file {
            // Method names are untrusted. Never include SQL, values, request headers or credentials.
            let method = audit_method(method);
            let line = json!({"ts_ms":SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis(),
                "peer":peer.ip().to_string(),"principal":principal,"rpc":method,"elapsed_us":micros,
                "outcome":if denied {"denied"} else if !ok {"error"} else {"ok"}});
            let mut sink = file.lock().unwrap_or_else(|p| p.into_inner());
            if writeln!(sink, "{line}").is_err() {
                self.audit_errors.fetch_add(1, Relaxed);
            }
        }
    }

    fn samples(&self) -> String {
        use std::fmt::Write as _;
        let mut body = String::new();
        for (key, counter) in [
            ("connections_total", &self.accepted),
            ("connections_active", &self.active),
            ("connections_rejected_total", &self.rejected),
            ("authentication_failures_total", &self.auth_failed),
            ("transport_errors_total", &self.transport_errors),
            ("worker_panics_total", &self.panics),
            ("rpc_total", &self.requests),
            ("rpc_errors_total", &self.errors),
            ("rpc_denied_total", &self.denied),
            ("rpc_duration_microseconds_total", &self.duration_us),
            ("audit_errors_total", &self.audit_errors),
        ] {
            let kind = if key.ends_with("_total") {
                "counter"
            } else {
                "gauge"
            };
            let _ = writeln!(
                body,
                "# TYPE hive_{key} {kind}\nhive_{key} {}",
                counter.load(Relaxed)
            );
        }
        body
    }

    /// The diagnostics listener is always loopback-only. One bounded request per connection.
    pub fn serve(&self, socket: TcpStream, warehouse: &Path, catalog: &Path) -> io::Result<()> {
        let socket = crate::socket::Socket::new(socket, Duration::from_secs(2));
        let mut input = BufReader::new(&socket).take(4096);
        let mut first = String::new();
        input.read_line(&mut first)?;
        let mut header = String::new();
        loop {
            header.clear();
            if input.read_line(&mut header)? == 0 {
                return Ok(());
            }
            if matches!(header.as_str(), "\r\n" | "\n") {
                break;
            }
        }
        let mut parts = first.split_whitespace();
        let (status, body) = match (parts.next(), parts.next()) {
            (Some("GET"), Some("/metrics")) => ("200 OK", self.samples()),
            (Some("GET"), Some("/healthz")) => ("200 OK", "ok\n".to_owned()),
            (Some("GET"), Some("/readyz")) => {
                if !self.draining.load(Relaxed)
                    && warehouse.is_dir()
                    && (catalog.is_file()
                        || std::env::var_os("HIVE_METASTORE_DB_URL").is_some()
                        || std::env::var_os("HIVE_METASTORE_DB_URL_FILE").is_some())
                    && {
                        let deadline = Instant::now() + Duration::from_secs(1);
                        hive_metastore::Catalog::open_read_cancellable(catalog, warehouse, || {
                            if Instant::now() >= deadline {
                                return Err(hive_metastore::Error::Invalid(
                                    "readiness deadline exceeded".into(),
                                ));
                            }
                            Ok(())
                        })
                        .is_ok()
                    }
                    && self.audit_errors.load(Relaxed) == 0
                {
                    ("200 OK", "ready\n".to_owned())
                } else {
                    ("503 Service Unavailable", "not ready\n".to_owned())
                }
            }
            _ => ("404 Not Found", "not found\n".to_owned()),
        };
        socket.begin_io();
        write!(
            &socket,
            "HTTP/1.1 {status}\r\nConnection: close\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    #[test]
    fn rejects_managed_and_protected_audit_aliases() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let mut args = crate::Args::parse_from(["test", "hiveserver2"]);
        args.warehouse = dir.path().join("warehouse");
        args.metastore = dir.path().join("catalog");
        hive_metastore::Catalog::open(&args.metastore, &args.warehouse)?;
        std::fs::hard_link(&args.metastore, dir.path().join("alias"))?;
        for file in [
            "warehouse/log",
            "warehouse/../catalog",
            "catalog.lock",
            "catalog.managed-journal.json",
            "alias",
        ] {
            args.audit_log = Some(dir.path().join(file));
            assert!(validate_audit_path(&args).is_err(), "{file}");
        }
        args.audit_log = Some(dir.path().join("audit.jsonl"));
        validate_audit_path(&args)?;
        std::fs::write(args.audit_log.as_ref().unwrap(), "")?;
        std::fs::remove_file(&args.metastore)?;
        // Database authority legitimately has no catalog JSON. Existing audit
        // sinks remain valid, while that absent reserved name stays protected.
        validate_audit_path(&args)?;
        args.audit_log = Some(args.metastore.clone());
        assert!(validate_audit_path(&args).is_err());
        assert_eq!(audit_method("very_secret_method"), "unknown");
        Ok(())
    }
}
