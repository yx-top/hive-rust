"""Real private MIT KDC + RFC 4752 privacy + native mTLS HS2/HMS E2E.

Linux only. Requires local MIT kdb5_util/kadmin.local/krb5kdc/kinit.mit,
python-gssapi and openssl. --runtime selects a privately unpacked MIT runtime.
All realm configuration, databases, keytabs, ccaches and TLS keys live in an
owned /tmp directory and are removed. No system configuration or real user
credentials are read or changed. KDC DNS discovery is disabled, and all service
listeners including the KDC are asserted to be IPv4 loopback only.
"""
import argparse
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import queue
import secrets
import shutil
import socket
import ssl
import struct
import subprocess
import sys
import tempfile
import threading
import time


ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("kerberos_wire", ROOT / "tools/linux-e2e.py")
wire = importlib.util.module_from_spec(spec)
spec.loader.exec_module(wire)


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def command(args, env, timeout=20):
    completed = subprocess.run(list(map(str, args)), env=env, capture_output=True, timeout=timeout)
    if completed.returncode:
        # Diagnostics are local to this private realm; never include argv, as
        # kdb5_util's generated test-only master password is passed with -P.
        raise RuntimeError(Path(args[0]).name + " failed: " + completed.stderr.decode(errors="replace")[-1500:])
    return completed.stdout


def ephemeral_port():
    for _ in range(10):
        with socket.socket() as tcp, socket.socket(type=socket.SOCK_DGRAM) as udp:
            tcp.bind(("127.0.0.1", 0))
            port = tcp.getsockname()[1]
            try:
                udp.bind(("127.0.0.1", port))
                return port
            except OSError:
                pass
    raise RuntimeError("unable to reserve a private TCP/UDP port")


def loopback_sockets(process, expected_ports):
    inodes = set()
    for fd in Path("/proc" + "/" + str(process.pid) + "/fd").iterdir():
        try:
            target = os.readlink(fd)
            if target.startswith("socket:["):
                inodes.add(target[8:-1])
        except FileNotFoundError:
            pass
    actual = []
    for protocol in ("tcp", "udp", "tcp6", "udp6"):
        for line in Path("/proc/net/" + protocol).read_text().splitlines()[1:]:
            columns = line.split()
            if columns[9] not in inodes:
                continue
            address, port = columns[1].split(":")
            require(address == "0100007F", "private service unexpectedly opened a non-IPv4-loopback socket")
            require(int(port, 16) in expected_ports, "private service opened an unexpected port")
            actual.append({"protocol": protocol, "address": "127.0.0.1", "port": int(port, 16)})
    require(actual, "private service has no inspectable loopback socket")
    return actual


class Child:
    def __init__(self, argv, env, run, name, startup=None):
        self.log = run / (name + ".stderr")
        self.sink = self.log.open("xb")
        self.process = subprocess.Popen(list(map(str, argv)), env=env, stdout=subprocess.PIPE,
                                        stderr=self.sink, text=True)
        self.lines = queue.Queue()
        def reader():
            for line in self.process.stdout:
                self.lines.put(line.strip())
            self.lines.put(None)
        self.thread = threading.Thread(target=reader, daemon=True)
        self.thread.start()
        if startup:
            self.announce(startup)

    def announce(self, prefix):
        try:
            line = self.lines.get(timeout=15)
        except queue.Empty as error:
            self.sink.flush()
            raise RuntimeError("service startup timed out: " + self.log.read_text(errors="replace")[-1500:]) from error
        require(line is not None and line.startswith(prefix + " "),
                "service startup failed: " + self.log.read_text(errors="replace")[-1500:])
        return line[len(prefix) + 1:]

    def close(self):
        if self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=6)
            except subprocess.TimeoutExpired:
                self.process.kill()
        self.process.wait(timeout=5)
        self.thread.join(timeout=1)
        self.process.stdout.close()
        self.sink.close()


def setup_realm(run, runtime, env):
    realm = "HIVETEST-" + secrets.token_hex(5).upper() + ".INVALID"
    port = ephemeral_port()
    plugin = runtime / "usr/lib/x86_64-linux-gnu/krb5/plugins"
    config = run / "krb5.conf"
    profile = run / "kdc.conf"
    config.write_text("""[libdefaults]
 default_realm = {realm}
 dns_lookup_realm = false
 dns_lookup_kdc = false
 rdns = false
 dns_canonicalize_hostname = false
 udp_preference_limit = 1
 plugin_base_dir = {plugin}
 default_ccache_name = FILE:{run}/unused-ccache
 default_client_keytab_name = FILE:{run}/unused-client.keytab
[realms]
 {realm} = {{
  kdc = 127.0.0.1:{port}
 }}
[dbmodules]
 db_module_dir = {plugin}/kdb
 private_db = {{
  db_library = db2
  database_name = {run}/principal
 }}
""".format(realm=realm, plugin=plugin, run=run, port=port))
    profile.write_text("""[kdcdefaults]
 kdc_listen = 127.0.0.1:{port}
 kdc_tcp_listen = 127.0.0.1:{port}
[realms]
 {realm} = {{
  database_module = private_db
  database_name = {run}/principal
  key_stash_file = {run}/stash
  acl_file = {run}/kadm5.acl
  max_life = 1h
  max_renewable_life = 1h
 }}
[dbmodules]
 db_module_dir = {plugin}/kdb
 private_db = {{
  db_library = db2
  database_name = {run}/principal
 }}
[logging]
 kdc = FILE:{run}/kdc.log
 admin_server = FILE:{run}/kadmin.log
""".format(realm=realm, plugin=plugin, run=run, port=port))
    (run / "kadm5.acl").write_text("")
    env.update(KRB5_CONFIG=str(config), KRB5_KDC_PROFILE=str(profile),
               KRB5CCNAME="FILE:" + str(run / "unused-ccache"),
               KRB5_KTNAME="FILE:" + str(run / "service.keytab"),
               KRB5_CLIENT_KTNAME="FILE:" + str(run / "unused-client.keytab"))
    env.pop("KRB5_TRACE", None)
    command([runtime / "usr/sbin/kdb5_util", "-r", realm, "create", "-s", "-P", secrets.token_urlsafe(32)], env)
    for name in ("hive/localhost", "other/localhost", "alice", "bob", "admin", "outsider"):
        principal = name + "@" + realm
        command([runtime / "usr/sbin/kadmin.local", "-r", realm, "-q", "addprinc -randkey " + principal], env)
        if name != "other/localhost":
            keytab = run / ("service.keytab" if name == "hive/localhost" else name + ".keytab")
            command([runtime / "usr/sbin/kadmin.local", "-r", realm, "-q", "ktadd -k " + str(keytab) + " -norandkey " + principal], env)
            keytab.chmod(0o600)
    kdc = Child([runtime / "usr/sbin/krb5kdc", "-n", "-r", realm, "-P", run / "kdc.pid"], env, run, "kdc")
    try:
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if kdc.process.poll() is not None:
                logs = kdc.log.read_text(errors="replace")
                if (run / "kdc.log").exists():
                    logs += (run / "kdc.log").read_text(errors="replace")
                raise RuntimeError("private KDC exited: " + logs[-1500:])
            try:
                with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                    break
            except OSError:
                time.sleep(0.025)
        listeners = loopback_sockets(kdc.process, {port})
        for user in ("alice", "bob", "admin", "outsider"):
            user_env = dict(env, KRB5CCNAME="FILE:" + str(run / (user + ".ccache")))
            command([runtime / "usr/bin/kinit.mit", "-k", "-t", run / (user + ".keytab"), user + "@" + realm], user_env)
        return realm, kdc, listeners
    except BaseException:
        kdc.close()
        raise


def tls_material(run, env, realm):
    def openssl(*arguments):
        return command(["openssl", *arguments], env)
    openssl("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", run / "ca.key",
            "-out", run / "ca.pem", "-subj", "/CN=Private-Kerberos-Test-CA", "-days", "1")
    identities = {}
    for name in ("server", "alice", "bob", "admin"):
        ext = run / (name + ".ext")
        ext.write_text("basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\n" +
                       ("extendedKeyUsage=serverAuth\nsubjectAltName=DNS:localhost,IP:127.0.0.1\n" if name == "server"
                        else "extendedKeyUsage=clientAuth\n"))
        openssl("req", "-new", "-newkey", "rsa:2048", "-nodes", "-keyout", run / (name + ".key"),
                "-out", run / (name + ".csr"), "-subj", "/CN=" + name)
        openssl("x509", "-req", "-in", run / (name + ".csr"), "-CA", run / "ca.pem", "-CAkey", run / "ca.key",
                "-CAcreateserial", "-out", run / (name + ".pem"), "-days", "1", "-extfile", ext)
        (run / (name + ".key")).chmod(0o600)
        if name != "server":
            identities[name + "@" + realm] = {"cert": str(run / (name + ".pem")), "key": str(run / (name + ".key"))}
    clients = {}
    for name, role in (("alice", "reader"), ("bob", "writer"), ("admin", "admin")):
        der = ssl.PEM_cert_to_DER_cert((run / (name + ".pem")).read_text())
        clients[hashlib.sha256(der).hexdigest()] = {"name": name + "@" + realm, "role": role}
    (run / "backend-policy.json").write_text(json.dumps({"clients": clients}))
    (run / "gateway-policy.json").write_text(json.dumps({"backend_ca": str(run / "ca.pem"), "principals": identities}))


class SaslSocket:
    def __init__(self, port, principal, service, cache, layer=4, authzid=b"", encrypt=True):
        import gssapi
        self.raw = socket.create_connection(("127.0.0.1", port), timeout=5)
        self.raw.settimeout(5)
        self.pending = bytearray()
        self.encrypt = encrypt
        self.last_frame = None
        try:
            creds = gssapi.Credentials(name=gssapi.Name(principal, name_type=gssapi.NameType.kerberos_principal),
                                       usage="initiate", store={"ccache": "FILE:" + str(cache)})
            flags = [gssapi.RequirementFlag.mutual_authentication, gssapi.RequirementFlag.integrity,
                     gssapi.RequirementFlag.confidentiality, gssapi.RequirementFlag.out_of_sequence_detection,
                     gssapi.RequirementFlag.replay_detection]
            self.context = gssapi.SecurityContext(name=gssapi.Name(service, name_type=gssapi.NameType.kerberos_principal),
                creds=creds, mech=gssapi.MechType.kerberos, flags=flags, usage="initiate")
            self.token(1, b"GSSAPI")
            output = self.context.step(None)
            self.token(2, output or b"")
            for _ in range(8):
                if self.context.complete:
                    break
                status, response = self.read_token()
                require(status == 2, "Kerberos server rejected GSS authentication")
                output = self.context.step(response)
                self.token(2, output or b"")
            require(self.context.complete, "GSS negotiation did not complete")
            status, proposal = self.read_token()
            require(status == 2, "server rejected Kerberos principal")
            proposal = self.context.unwrap(proposal).message
            require(len(proposal) == 4 and proposal[0] == 4, "gateway did not require RFC 4752 privacy")
            self.max_plain = self.context.get_wrap_size_limit(min(int.from_bytes(proposal[1:], "big"), 65536), encrypted=True)
            choice = bytes([layer]) + (65536).to_bytes(3, "big") + authzid
            self.token(2, self.context.wrap(choice, encrypt=False).message)
            status, response = self.read_token()
            require(status == 5 and not response, "gateway rejected security layer/identity/backend")
        except BaseException:
            self.raw.close()
            raise

    def exact(self, size):
        chunks = bytearray()
        while len(chunks) < size:
            data = self.raw.recv(size - len(chunks))
            if not data:
                raise EOFError("SASL peer closed")
            chunks.extend(data)
        return bytes(chunks)

    def token(self, status, data):
        self.raw.sendall(struct.pack("!BI", status, len(data)) + data)

    def read_token(self):
        status, size = struct.unpack("!BI", self.exact(5))
        require(size <= 1024 * 1024, "oversized SASL token")
        return status, self.exact(size)

    def sendall(self, data):
        for offset in range(0, len(data), self.max_plain):
            wrapped = self.context.wrap(data[offset:offset + self.max_plain], encrypt=self.encrypt)
            self.last_frame = struct.pack("!I", len(wrapped.message)) + wrapped.message
            self.raw.sendall(self.last_frame)

    def recv(self, size):
        if not self.pending:
            length, = struct.unpack("!I", self.exact(4))
            require(0 < length <= 65536, "oversized encrypted SASL frame")
            result = self.context.unwrap(self.exact(length))
            require(result.encrypted and result.message, "gateway returned an unprotected data frame")
            self.pending.extend(result.message)
        result = bytes(self.pending[:size])
        del self.pending[:size]
        return result

    def close(self):
        self.raw.close()


class Client(wire.Client):
    def __init__(self, port, user, realm, run, **options):
        self.socket = SaslSocket(port, user + "@" + realm, "hive/localhost@" + realm,
                                 run / (user + ".ccache"), **options)
        self.seq = 0
        self.principal = user + "@" + realm

    def open(self, username=None):
        return self.hs("OpenSession", {1: wire.value(8, 5), 2: wire.string(username or self.principal)})[3]


def rejected(call):
    try:
        result = call()
        if result is not None and hasattr(result, "close"):
            result.close()
    except Exception as error:
        require(not isinstance(error, (TimeoutError, socket.timeout)), "rejection stalled instead of failing closed")
        return
    raise AssertionError("unauthorized operation unexpectedly succeeded")


def denied(call):
    try:
        call()
    except Exception as error:
        require("permission denied" in str(error).lower(), "expected an explicit native permission denial")
        return
    raise AssertionError("unauthorized statement unexpectedly succeeded")


def run_checks(args, run, report):
    runtime = args.runtime.resolve(strict=True)
    env = dict(os.environ)
    env["PYTHONPATH"] = str(runtime / "usr/lib/python3/dist-packages")
    env["LD_LIBRARY_PATH"] = str(runtime / "usr/lib/x86_64-linux-gnu")
    env["PATH"] = str(runtime / "usr/bin") + ":" + str(runtime / "usr/sbin") + ":" + env.get("PATH", "")
    realm, kdc, listeners = setup_realm(run, runtime, env)
    children, connections = [kdc], []
    report["kdc"] = {"implementation": "MIT Kerberos", "realm": realm, "listeners": listeners,
                     "real_user_credentials_used": False, "dns_discovery": False}
    def check(name, action):
        start = time.monotonic()
        try:
            action()
        except Exception:
            report["checks"].append({"name": name, "status": "failed"})
            raise
        report["checks"].append({"name": name, "status": "passed", "seconds": round(time.monotonic() - start, 4)})
    try:
        # Configure only this test interpreter and its child environment, before
        # constructing any GSS credential or context. No shell/global settings.
        for name in ("KRB5_CONFIG", "KRB5_KDC_PROFILE", "KRB5CCNAME", "KRB5_KTNAME", "KRB5_CLIENT_KTNAME"):
            os.environ[name] = env[name]
        os.environ.pop("KRB5_TRACE", None)
        sys.path.insert(0, str(runtime / "usr/lib/python3/dist-packages"))
        import gssapi
        check("real_kdc_issued_four_private_user_tickets", lambda: require(
            all((run / (name + ".ccache")).stat().st_size > 0 for name in ("alice", "bob", "admin", "outsider")),
            "missing private ticket cache"))
        tls_material(run, env, realm)
        binary = run / "hive-service"
        shutil.copy2(args.binary.resolve(strict=True), binary)
        report["binary_sha256"] = hashlib.sha256(binary.read_bytes()).hexdigest()
        endpoints = {}
        for service in ("hiveserver2", "metastore"):
            backend = Child([binary, service, "--listen", "127.0.0.1:0", "--admin-listen", "127.0.0.1:0",
                "--warehouse", run / "warehouse", "--metastore", run / "catalog.json",
                "--tls-cert", run / "server.pem", "--tls-key", run / "server.key", "--client-ca", run / "ca.pem",
                "--access-policy", run / "backend-policy.json", "--audit-log", run / (service + ".audit.jsonl")], env, run, service)
            children.append(backend)
            backend_port = int(backend.announce("listening").rsplit(":", 1)[1])
            admin_port = int(backend.announce("admin").rsplit(":", 1)[1])
            loopback_sockets(backend.process, {backend_port, admin_port})
            gateway = Child([sys.executable, ROOT / "tools/kerberos-gateway.py", "--host", "127.0.0.1", "--port", "0",
                "--principal", "hive/localhost@" + realm, "--policy", run / "gateway-policy.json",
                "--backend", "127.0.0.1", "--backend-port", str(backend_port), "--backend-name", "localhost"], env, run, service + "-gateway")
            children.append(gateway)
            gateway_port = int(gateway.announce("listening"))
            loopback_sockets(gateway.process, {gateway_port})
            endpoints[service] = gateway_port
        hs_port, hm_port = endpoints["hiveserver2"], endpoints["metastore"]
        def invalid_sasl(oversized=False):
            with socket.create_connection(("127.0.0.1", hs_port), timeout=5) as raw:
                raw.settimeout(5)
                if oversized:
                    raw.sendall(struct.pack("!BI", 1, 6) + b"GSSAPI" + struct.pack("!BI", 2, 1024 * 1024 + 1))
                else:
                    raw.sendall(struct.pack("!BI", 1, 5) + b"PLAIN")
                data = bytearray()
                while len(data) < 5:
                    part = raw.recv(5 - len(data))
                    require(part, "SASL reject response missing")
                    data.extend(part)
                status, size = struct.unpack("!BI", data)
                require(status == 3 and size <= 256, "non-GSS/oversized SASL request was not rejected")
        check("password_mechanism_rejected", invalid_sasl)
        check("oversized_negotiation_token_rejected", lambda: invalid_sasl(True))
        check("missing_ticket_cache_cannot_use_ambient_credentials", lambda: rejected(lambda: gssapi.Credentials(
            name=gssapi.Name("alice@" + realm, name_type=gssapi.NameType.kerberos_principal), usage="initiate",
            store={"ccache": "FILE:" + str(run / "missing.ccache")})))
        check("valid_but_unmapped_principal_rejected", lambda: rejected(lambda: Client(hs_port, "outsider", realm, run)))
        check("wrong_service_ticket_rejected", lambda: rejected(lambda: SaslSocket(hs_port, "alice@" + realm,
            "other/localhost@" + realm, run / "alice.ccache")))
        for layer in (1, 2):
            check("privacy_downgrade_" + str(layer) + "_rejected", lambda layer=layer:
                  rejected(lambda: Client(hs_port, "alice", realm, run, layer=layer)))
        check("authorization_identity_spoof_rejected", lambda: rejected(lambda:
              Client(hs_port, "alice", realm, run, authzid=("admin@" + realm).encode())))
        def unencrypted():
            client = Client(hs_port, "alice", realm, run, encrypt=False)
            try:
                rejected(client.open)
            finally:
                client.close()
        check("integrity_only_data_frame_rejected", unencrypted)
        def replay():
            client = Client(hs_port, "alice", realm, run)
            try:
                client.open()
                client.socket.raw.sendall(client.socket.last_frame)
                rejected(lambda: client.socket.recv(1))
            finally:
                client.close()
        check("replayed_encrypted_data_frame_rejected", replay)
        admin, alice, bob = (Client(hs_port, name, realm, run) for name in ("admin", "alice", "bob"))
        connections.extend((admin, alice, bob))
        sessions = {name: client.open() for name, client in (("admin", admin), ("alice", alice), ("bob", bob))}
        secret = "KERBEROS_SQL_CANARY_" + secrets.token_hex(8)
        check("admin_create_insert_through_real_kerberos", lambda: (
            admin.sql(sessions["admin"], "CREATE TABLE kerberos_items (id INT, payload STRING)"),
            admin.sql(sessions["admin"], "INSERT INTO kerberos_items VALUES (1, '" + secret + "')")))
        check("writer_insert_through_real_kerberos", lambda: bob.sql(sessions["bob"],
            "INSERT INTO kerberos_items VALUES (2, 'writer')"))
        check("reader_query_through_real_kerberos", lambda: require(alice.sql(sessions["alice"],
            "SELECT id, payload FROM kerberos_items ORDER BY id", True) == [[1, secret], [2, "writer"]], "query rows differ"))
        check("reader_insert_denied", lambda: denied(lambda: alice.sql(sessions["alice"],
            "INSERT INTO kerberos_items VALUES (3, 'denied')")))
        check("writer_ddl_denied", lambda: denied(lambda: bob.sql(sessions["bob"], "DROP TABLE kerberos_items")))
        def spoof_username():
            client = Client(hs_port, "alice", realm, run)
            try:
                denied(lambda: client.open("admin@" + realm))
            finally:
                client.close()
        check("hs2_username_cannot_override_kerberos_identity", spoof_username)
        hm_alice, hm_admin = (Client(hm_port, name, realm, run) for name in ("alice", "admin"))
        connections.extend((hm_alice, hm_admin))
        check("hms_metadata_over_real_kerberos", lambda: require(b"kerberos_items" in
            hm_alice.call("get_all_tables", {1: wire.string("default")})[0][1][1], "HMS table missing"))
        def hms_denial():
            try:
                response = hm_alice.call("create_database", {1: wire.object_value({1: wire.string("forbidden_kerberos_db")})})
            except AssertionError as error:
                require(str(error) == "RPC returned an application exception", "unexpected HMS denial")
            else:
                require(0 not in response and bool(response), "HMS reader created database")
            require(b"forbidden_kerberos_db" not in hm_alice.call("get_all_databases", {})[0][1][1],
                    "denied HMS write changed metadata")
        check("hms_reader_write_denied", hms_denial)
        check("hms_admin_write", lambda: require(hm_admin.call("create_database", {
            1: wire.object_value({1: wire.string("kerberos_admin_db")})}) == {}, "HMS admin create failed"))
        check("hms_admin_write_visible_to_reader", lambda: require(b"kerberos_admin_db" in
            hm_alice.call("get_all_databases", {})[0][1][1], "HMS admin write not visible"))
        check("denied_writes_left_rows_intact", lambda: require(alice.sql(sessions["alice"],
            "SELECT COUNT(*) FROM kerberos_items", True) == [[2]], "denied writes changed data"))
        for name, client in (("admin", admin), ("alice", alice), ("bob", bob)):
            client.hs("CloseSession", {1: sessions[name]})
        for client in connections:
            client.close()
        connections.clear()
        def audit():
            for service in ("hiveserver2", "metastore"):
                records = [json.loads(line) for line in (run / (service + ".audit.jsonl")).read_text().splitlines()]
                require(records and any(item["principal"] == "alice@" + realm for item in records), "certificate mapping not audited")
                require(any(item["outcome"] == "denied" for item in records), "authorization denial missing from audit")
            for path in run.glob("*.stderr"):
                require(secret not in path.read_text(errors="replace"), "SQL leaked into diagnostics")
            for path in run.glob("*.audit.jsonl"):
                require(secret not in path.read_text(), "SQL leaked into audit")
        check("kerberos_identity_preserved_and_sql_not_logged", audit)
        report["rfc4752_security_layer"] = "privacy (auth-conf), downgrade rejected"
        report["backend_identity"] = "distinct per-principal mTLS client certificates; native reader/writer/admin policy"
    finally:
        for client in connections:
            client.close()
        for child in reversed(children):
            child.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--runtime", type=Path, default=ROOT / "target/krbtest/runtime")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    report = {"status": "running", "checks": [], "network": "loopback_only", "real_kdc": True,
              "system_configuration_modified": False, "real_user_credentials_used": False}
    owned = None
    try:
        require(sys.platform.startswith("linux"), "this private KDC suite requires Linux")
        with tempfile.TemporaryDirectory(prefix="hive-private-kdc-", dir="/tmp") as directory:
            owned = directory
            run = Path(directory)
            run.chmod(0o700)
            run_checks(args, run, report)
        report["status"] = "passed"
    except Exception as error:
        message = str(error)
        if owned:
            message = message.replace(owned, "<private-test>")
        report.update(status="failed", error=message)
    text = json.dumps(report, indent=2)
    if args.output:
        with args.output.open("x", encoding="utf-8") as stream:
            stream.write(text + "\n")
    print(text)
    return 0 if report["status"] == "passed" else 1


if __name__ == "__main__":
    sys.exit(main())
