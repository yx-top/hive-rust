"""Run with: python -m unittest discover -s tests -p test_volume_backup.py -v"""
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

SCRIPT = Path(__file__).resolve().parents[1] / "tools/volume-backup.py"
SPEC = importlib.util.spec_from_file_location("volume_backup", SCRIPT)
volume = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(volume)


class VolumeBackupTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.base = Path(self.temporary.name)
        self.state = self.base / "state"
        self.state.mkdir()
        data = self.state / "warehouse/default.db/hive-owned/day=today"
        data.mkdir(parents=True)
        (data / "data.tsv").write_bytes("7\t中文\n".encode())
        (self.state / "empty").mkdir()
        (self.state / "metastore.json.lock").touch()
        self.catalog = {"version": 1, "databases": {"default": {
            "name": "default", "location": "/var/lib/hive/warehouse/default.db", "tables": {
                "events": {"name": "events", "location": "/var/lib/hive/warehouse/default.db/hive-owned",
                           "partitions": [{"values": ["today"],
                                           "location": "/var/lib/hive/warehouse/default.db/hive-owned/day=today"}]}}}}}
        self.write_catalog()
        self.destination = self.base / "backup"
        self.restored = self.base / "restored"

    def write_catalog(self):
        (self.state / "metastore.json").write_text(json.dumps(self.catalog), encoding="utf-8")

    def backup(self):
        return volume.backup(self.state, self.destination)

    def cli(self, *arguments):
        return subprocess.run([sys.executable, str(SCRIPT), *map(str, arguments)],
                              capture_output=True, text=True, timeout=15)

    def test_roundtrip_keeps_catalog_bytes_and_absolute_locations(self):
        original = (self.state / "metastore.json").read_bytes()
        result = self.backup()
        self.assertEqual(result["mount_point"], "/var/lib/hive")
        self.assertEqual(volume.verify(self.destination), result)
        volume.restore(self.destination, self.restored)
        self.assertEqual(volume.inventory(self.state), volume.inventory(self.restored))
        self.assertEqual((self.restored / "metastore.json").read_bytes(), original)
        self.assertTrue((self.restored / "empty").is_dir())
        self.assertEqual(self.cli("verify", "--backup", self.destination).returncode, 0)

    def test_cli_requires_offline_attestation_and_reports_mount(self):
        rejected = self.cli("backup", "--state", self.state, "--backup", self.destination)
        self.assertNotEqual(rejected.returncode, 0)
        accepted = self.cli("backup", "--state", self.state, "--backup", self.destination, "--services-stopped")
        self.assertEqual(accepted.returncode, 0, accepted.stderr)
        restored = self.cli("restore", "--backup", self.destination, "--state", self.restored)
        self.assertEqual(restored.returncode, 0, restored.stderr)
        self.assertEqual(json.loads(restored.stdout)["restore_mount_point"], "/var/lib/hive")

    def test_existing_backup_and_state_are_never_overwritten(self):
        self.backup()
        with self.assertRaises(volume.BackupError):
            self.backup()
        self.restored.mkdir()
        sentinel = self.restored / "untouched"
        sentinel.write_bytes(b"keep")
        with self.assertRaises(volume.BackupError):
            volume.restore(self.destination, self.restored)
        self.assertEqual(sentinel.read_bytes(), b"keep")

    def test_overlapping_paths_are_rejected(self):
        with self.assertRaises(volume.BackupError):
            volume.backup(self.state, self.state / "backup")
        self.backup()
        with self.assertRaises(volume.BackupError):
            volume.restore(self.destination, self.destination / "state")

    def test_unfinished_journals_and_rollback_directories_are_rejected(self):
        for name in ["metastore.json.managed-journal.json", ".hive-journal-abcd", ".rollback-abcd", ".hive-intent-abcd"]:
            with self.subTest(name=name):
                path = self.state / name
                path.write_bytes(b"pending")
                with self.assertRaises(volume.BackupError):
                    self.backup()
                path.unlink()
                self.assertFalse(self.destination.exists())

    def test_outside_and_remote_catalog_locations_are_rejected(self):
        database = self.catalog["databases"]["default"]
        for value in ["/etc", "/var/lib/hive/../outside", "webhdfs://host/data", "/var/lib/hive-elsewhere/data"]:
            with self.subTest(location=value):
                database["location"] = value
                self.write_catalog()
                with self.assertRaises(volume.BackupError):
                    self.backup()
                self.assertFalse(self.destination.exists())

    def test_corruption_and_extra_payload_files_fail_before_restore(self):
        self.backup()
        data = self.destination / "data/warehouse/default.db/hive-owned/day=today/data.tsv"
        data.write_bytes(b"tampered")
        with self.assertRaises(volume.BackupError):
            volume.restore(self.destination, self.restored)
        self.assertFalse(self.restored.exists())

    def test_traversal_manifest_is_rejected(self):
        self.backup()
        path = self.destination / "manifest.json"
        manifest = json.loads(path.read_text(encoding="utf-8"))
        manifest["entries"][0]["path"] = "../victim"
        path.write_text(json.dumps(manifest), encoding="utf-8")
        with self.assertRaises(volume.BackupError):
            volume.restore(self.destination, self.restored)
        self.assertFalse(self.restored.exists())

    def test_extra_payload_file_is_rejected(self):
        self.backup()
        (self.destination / "data/unlisted").write_bytes(b"not in manifest")
        with self.assertRaises(volume.BackupError):
            volume.restore(self.destination, self.restored)
        self.assertFalse(self.restored.exists())

    def test_duplicate_json_keys_are_rejected(self):
        (self.state / "metastore.json").write_text('{"version":1,"version":1,"databases":{}}', encoding="utf-8")
        with self.assertRaises(volume.BackupError):
            self.backup()

    def test_hardlinks_are_rejected(self):
        original = self.state / "metastore.json"
        try:
            os.link(original, self.state / "linked")
        except OSError as error:
            self.skipTest(str(error))
        with self.assertRaises(volume.BackupError):
            self.backup()

    def test_symlink_and_symlink_ancestor_are_rejected(self):
        target = self.base / "external"
        target.mkdir()
        try:
            os.symlink(target, self.state / "link", target_is_directory=True)
        except OSError as error:
            self.skipTest(str(error))
        with self.assertRaises(volume.BackupError):
            self.backup()
        alias = self.base / "alias"
        os.symlink(self.state, alias, target_is_directory=True)
        with self.assertRaises(volume.BackupError):
            volume.backup(alias, self.destination)

    @unittest.skipUnless(hasattr(os, "mkfifo"), "FIFO requires POSIX")
    def test_special_files_are_rejected(self):
        os.mkfifo(self.state / "fifo")
        with self.assertRaises(volume.BackupError):
            self.backup()

    def test_changed_source_leaves_an_incomplete_backup(self):
        original = volume.copy_files
        def changing(source, target, entries):
            original(source, target, entries)
            (source / "changed").write_bytes(b"concurrent writer")
        with mock.patch.object(volume, "copy_files", side_effect=changing):
            with self.assertRaises(volume.BackupError):
                self.backup()
        self.assertTrue(self.destination.exists())
        self.assertFalse((self.destination / "manifest.json").exists())
        with self.assertRaises(volume.BackupError):
            volume.verify(self.destination)

    def test_snapshot_flag_rejects_writable_filesystem(self):
        if hasattr(os, "statvfs") and os.statvfs(self.state).f_flag & os.ST_RDONLY:
            self.skipTest("fixture is already read-only")
        with self.assertRaises(volume.BackupError):
            volume.backup(self.state, self.destination, snapshot=True)

    def test_catalog_lock_contention_rejects_backup(self):
        with (self.state / "metastore.json.lock").open("rb") as held:
            if os.name == "nt":
                import msvcrt
                msvcrt.locking(held.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(held.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            with self.assertRaises(OSError):
                self.backup()
        self.assertFalse(self.destination.exists())


if __name__ == "__main__":
    unittest.main()
