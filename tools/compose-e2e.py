"""Exercise the release image using a unique disposable Compose project."""
import argparse
import json
import os
from pathlib import Path
import runpy
import shutil
import subprocess
import tempfile
import uuid

ROOT = Path(__file__).resolve().parents[1]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--image", default="hive-rust:local")
    args = parser.parse_args()
    fixture = runpy.run_path(str(ROOT / "tools/secure-e2e.py"))
    sql = fixture["sql"]
    require = fixture["require"]
    project = "hivecheck" + uuid.uuid4().hex[:16]
    with tempfile.TemporaryDirectory() as temp:
        directory = Path(temp)
        certs = fixture["certificates"](directory)
        public = directory / "server"
        public.mkdir()
        # Only the temporary server bundle is mounted, never CA/client keys.
        # Its host parent is a private temporary directory.
        for name in ("ca.pem", "server.pem", "server.key", "policy.json"):
            shutil.copyfile(directory / name, public / name)
            (public / name).chmod(0o444)
        public.chmod(0o755)
        env = dict(os.environ, HIVE_TLS_DIR=str(public), HIVE_HS2_PORT="0", HIVE_HMS_PORT="0",
                   HIVE_IMAGE=args.image)

        def compose(*cmd, capture=False):
            result = subprocess.run(["docker", "compose", "-p", project, "-f", str(ROOT / "deploy/compose.yaml"),
                                     *cmd], env=env, timeout=150, check=True, text=True,
                                    stdout=subprocess.PIPE if capture else None)
            return result.stdout.strip() if capture else None

        def port(service, number):
            address = compose("port", service, str(number), capture=True)
            require(address.startswith("127.0.0.1:"), "unexpected non-loopback binding")
            return int(address.rsplit(":", 1)[1])

        try:
            for cycle in range(2):
                compose("up", "-d", "--wait", "--wait-timeout", "90")
                hs, hm = port("hs2", 10000), port("hms", 9083)
                for service in ("hs2", "hms"):
                    require(compose("exec", "-T", service, "id", "-u", capture=True) == "10001",
                            "expected unprivileged service")
                if cycle == 0:
                    with fixture["hs2"](hs, certs, "root") as connection:
                        sql(connection, "CREATE TABLE smoke (id INT) STORED AS PARQUET")
                    with fixture["hs2"](hs, certs, "bob") as connection:
                        sql(connection, "INSERT INTO smoke VALUES (1), (2)")
                with fixture["hs2"](hs, certs, "alice") as connection:
                    require(sql(connection, "SELECT sum(id) FROM smoke", True) == [(3,)],
                            "unexpected sum after write or restart")
                    fixture["denied"](lambda: sql(connection, "DROP TABLE smoke"))
                with fixture["hms"](hm, certs, "alice") as client:
                    require("smoke" in client.get_all_tables("default"), "missing shared table")
                if cycle == 0:
                    compose("down")
            for service in ("hs2", "hms"):
                log = compose("exec", "-T", service, "cat", service + "-audit.jsonl", capture=True)
                records = [json.loads(line) for line in log.splitlines()]
                require(any(row["principal"] == "alice" for row in records), "missing reader audit")
                require("smoke" not in log, "sensitive audit data")
            print("PASS Compose mTLS, roles, HS2/HMS, health, non-root, audit and Parquet volume restart")
        finally:
            compose("down", "--volumes")


if __name__ == "__main__":
    main()
