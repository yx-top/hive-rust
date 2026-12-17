"""Round-trip an offline Hive state volume through real Linux CLI containers."""
import argparse
import os
from pathlib import Path
import subprocess
import sys
import tempfile

TOOL = Path(__file__).with_name("volume-backup.py")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--image", default="hive-rust:local")
    args = parser.parse_args()
    if hasattr(os, "geteuid") and os.geteuid() not in (0, 10001):
        parser.error("use UID 10001 or root to preserve the container's Linux file ownership")

    def hive(directory, sql):
        cmd = ["docker", "run", "--rm", "--pull=never", "--network=none", "--read-only",
               "--cap-drop=ALL", "--security-opt=no-new-privileges",
               "--user=10001:10001", "--tmpfs=/tmp:rw,noexec,nosuid,nodev,size=128m",
               "--mount", f"type=bind,src={directory},target=/var/lib/hive",
               "--entrypoint", "/usr/local/bin/hive", args.image, "-e", sql]
        return subprocess.check_output(cmd, timeout=45, text=True, encoding="utf-8")

    def offline(*arguments):
        subprocess.run([sys.executable, str(TOOL), *arguments], check=True, timeout=45)

    with tempfile.TemporaryDirectory() as temp:
        root = Path(temp)
        state, archive, restored = (root / name for name in ("state", "archive", "restored"))
        state.mkdir()
        # Only this disposable bind mount is writable by the image's service UID.
        state.chmod(0o777)
        query = "SELECT id, payload, dt FROM facts ORDER BY id"
        hive(state, "CREATE TABLE facts (id INT, payload STRING) PARTITIONED BY (dt INT) STORED AS ORC;"
                    "INSERT INTO facts PARTITION (dt=10) VALUES (1, 'one');"
                    "INSERT INTO facts PARTITION (dt=20) VALUES (2, 'two');")
        expected = "1\tone\t10\n2\ttwo\t20\n"
        if hive(state, query) != expected:
            raise ValueError("source rows differ")
        offline("backup", "--services-stopped", "--state", state, "--backup", archive)
        offline("verify", "--backup", archive)
        offline("restore", "--backup", archive, "--state", restored)
        if hive(restored, query) != expected:
            raise ValueError("restored partition rows differ")
        hive(restored, "INSERT INTO facts PARTITION (dt=20) VALUES (3, 'three')")
        if hive(restored, query) != expected + "3\tthree\t20\n" or hive(state, query) != expected:
            raise ValueError("state independence check failed")
        print("PASS offline backup, verify, restore, ORC partitions and independent post-restore writes")


if __name__ == "__main__":
    main()
