# Kerberos SASL gateway

`kerberos-gateway.py` accepts Thrift SASL GSSAPI using MIT Kerberos and RFC 4752
privacy (`auth-conf`). It forwards the authenticated stream over verified mTLS
to a native Rust HiveServer2 or metastore endpoint. Every allowed Kerberos
principal maps to a distinct client certificate; the Rust access policy maps
that certificate's SHA-256 fingerprint to its principal name and role.

This is a Python GSSAPI gateway, not native Rust GSSAPI. The automated acceptance
client uses real MIT GSSAPI and the Thrift binary wire format. Apache Java
HiveServer2/HMS, JDBC, Beeline, delegation tokens, cross-realm trust, ticket
renewal and enterprise KDC integration have not been exercised by this suite.

## Gateway configuration

Run on Linux with Python `gssapi` and the MIT runtime available. Provision the
service keytab and client certificates separately. Keep private keys and the
keytab readable only by the gateway account. Example policy:

```json
{
  "backend_ca": "/etc/hive-gateway/backend-ca.pem",
  "principals": {
    "alice@EXAMPLE.COM": {
      "cert": "/etc/hive-gateway/alice.pem",
      "key": "/etc/hive-gateway/alice.key"
    }
  }
}
```

The corresponding native `--access-policy` entry uses the SHA-256 hex digest of
the client certificate DER, for example:

```json
{"clients":{"<certificate-sha256>":{"name":"alice@EXAMPLE.COM","role":"reader"}}}
```

Start the native service with `--tls-cert`, `--tls-key`, `--client-ca`,
`--access-policy` and `--audit-log`, then start one gateway per endpoint:

```sh
KRB5_CONFIG=/etc/hive-gateway/krb5.conf \
KRB5_KTNAME=FILE:/etc/hive-gateway/service.keytab \
python3 tools/kerberos-gateway.py \
  --host 127.0.0.1 --port 10001 \
  --principal hive/localhost@EXAMPLE.COM \
  --policy /etc/hive-gateway/policy.json \
  --backend 127.0.0.1 --backend-port 10000 --backend-name localhost
```

The backend CA and hostname are verified. The backend must require client
certificates. Each configured principal must have a different certificate.
HS2 `OpenSession.username` must match the policy's complete principal name.
The RFC 4752 authorization identity must be empty or exactly the authenticated
Kerberos principal; it cannot select a different backend identity.

The gateway rejects password mechanisms, unmapped identities, incorrect service
tickets, plaintext/integrity-only data, privacy downgrades and replayed tokens.
Negotiation tokens are bounded to 1 MiB; encrypted data frames to 0xffffff bytes.
The default connection cap is 16 (`--max-connections`, maximum 512), handshake
timeout is 12 seconds, and relay inactivity timeout is 360 seconds (`--timeout`,
1–3600). SIGTERM/SIGINT close the listener and cancel owned connections.
Diagnostics contain exception types, without principal names, SQL or key material.

## Real private KDC acceptance

`kerberos-e2e.py` creates a new MIT realm, KDC database, service/user keytabs,
ticket caches and TLS CA/certificates inside its own mode-0700 `/tmp` directory.
It starts a real KDC, two native Rust services and two gateways. It disables DNS
discovery, sets private credential paths, inspects process socket ownership to
require IPv4 loopback, and removes all temporary credentials and child processes
on exit. No system Kerberos configuration or real user credentials are needed.

The private runtime at `target/krbtest/runtime` must provide Ubuntu 24-compatible
`krb5-kdc`, `krb5-admin-server`, `krb5-user`, `python3-gssapi`, their dependencies,
the `db2` KDB plugin, and `libverto-libevent` with `libevent-2.1-7t64`.
Use SHA-verified distribution packages unpacked with `dpkg-deb -x`; no system
installation is required. `openssl` must be available on PATH. The script uses
the selected runtime's executable and plugin paths explicitly.

From the repository root on Linux:

```sh
export k="$PWD/target/krbtest/runtime"
export PYTHONPATH="$k/usr/lib/python3/dist-packages"
export LD_LIBRARY_PATH="$k/usr/lib/x86_64-linux-gnu"
export PATH="$k/usr/bin:$k/usr/sbin:$PATH"
python3 tools/kerberos-e2e.py --binary target/linux/hive-service \
  --output target/krbtest/real-kdc-acceptance.json
```

`--output` creates a new report exclusively; use a new path for subsequent runs.
The report records the tested binary SHA-256 and each check. It contains no
keytabs, caches or private keys. The accepted run in
`target/krbtest/real-kdc-acceptance.json` passed all 23 checks with binary SHA-256
`8718a32b1a1b8c1caba1817a520cb13a26419b60aefef30b815fa0a20466c113`.

The checks include actual tickets for four private users, rejection of missing
and unmapped credentials, wrong-service tickets, mechanism/token attacks,
privacy downgrade, identity spoofing, unencrypted frames and replay. They also
exercise HS2 admin creation, writer insertion, reader queries, reader/writer
write restrictions, HMS reader/admin operations, preservation of denied-write
state, native principal audit records and exclusion of a SQL canary from logs.

If the private KDC reports `Cannot allocate memory - while creating main loop`,
check `ldd` on `libverto-libevent.so.1`; a missing `libevent-2.1.so.7` prevents
the event loop from loading. Resolve that dependency in the private runtime.
