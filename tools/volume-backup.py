#!/usr/bin/env python3
"""Offline, self-contained backups of the compose /var/lib/hive volume.

Examples (stop BOTH services first, or supply a filesystem read-only snapshot):
  volume-backup.py backup --state /snapshot/hive --backup /backups/hive-001 --services-stopped
  volume-backup.py verify --backup /backups/hive-001
  volume-backup.py restore --backup /backups/hive-001 --state /new-empty-volume

Restore into a NEW directory, then mount it at the recorded /var/lib/hive path.
Catalog bytes and absolute locations are never rewritten. External locations
outside that mount are rejected. TLS keys/policy in /run/hive need separate backup.
SHA-256 detects corruption; this format does not authenticate an untrusted backup.
"""
import argparse
import contextlib
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import stat
import sys


class BackupError(ValueError):
    pass


def require(condition, message):
    if not condition:
        raise BackupError(message)


def real(path, directory=None):
    info = path.lstat()
    require(not stat.S_ISLNK(info.st_mode) and not getattr(info, "st_file_attributes", 0) & 0x400,
            "symbolic link/reparse point rejected: " + str(path))
    require(stat.S_ISDIR(info.st_mode) if directory else stat.S_ISREG(info.st_mode),
            "special file or unexpected type: " + str(path))
    if not directory:
        require(info.st_nlink == 1, "hard-linked file rejected: " + str(path))
    return info


def absolute(path, existing=True):
    path = Path(os.path.abspath(path))
    for ancestor in reversed((path if existing else path.parent).parents):
        real(ancestor, True)
    real(path if existing else path.parent, True)
    return path


def relative(raw):
    require(isinstance(raw, str) and raw and "\\" not in raw and ":" not in raw,
            "invalid portable relative path")
    path = PurePosixPath(raw)
    require(not path.is_absolute() and all(part not in ("", ".", "..") for part in raw.split("/")),
            "path traversal rejected: " + raw)
    return path


def disjoint(first, second):
    require(first != second and first not in second.parents and second not in first.parents,
            "state and backup directories must not overlap")


def unfinished(name):
    return name.endswith(".managed-journal.json") or name.startswith(
        (".hive-journal-", ".rollback-", ".hive-intent-"))


def file_hash(path):
    before = real(path)
    flags = os.O_RDONLY | getattr(os, "O_BINARY", 0) | getattr(os, "O_NOFOLLOW", 0)
    digest = hashlib.sha256()
    with os.fdopen(os.open(path, flags), "rb") as stream:
        opened = os.fstat(stream.fileno())
        require((opened.st_dev, opened.st_ino) == (before.st_dev, before.st_ino), "file changed while opening")
        if before.st_size:
            for block in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(block)
        after = os.fstat(stream.fileno())
    require((before.st_size, before.st_mtime_ns, before.st_ino, before.st_dev) ==
            (after.st_size, after.st_mtime_ns, after.st_ino, after.st_dev), "file changed while reading: " + str(path))
    return digest.hexdigest()


def inventory(root):
    entries = []
    def visit(directory):
        for path in sorted(directory.iterdir()):
            raw = path.relative_to(root).as_posix()
            relative(raw)
            require(not unfinished(path.name), "unfinished journal/rollback rejected: " + raw)
            info = path.lstat()
            is_dir = stat.S_ISDIR(info.st_mode)
            info = real(path, is_dir)
            entry = {"path": raw, "type": "directory" if is_dir else "file",
                     "mode": stat.S_IMODE(info.st_mode) & 0o777,
                     "mtime_ns": info.st_mtime_ns,
                     "uid": info.st_uid if hasattr(os, "chown") else None,
                     "gid": info.st_gid if hasattr(os, "chown") else None}
            if is_dir:
                entries.append(entry)
                visit(path)
            else:
                entry.update(size=info.st_size, sha256=file_hash(path))
                entries.append(entry)
    real(root, True)
    visit(root)
    return sorted(entries, key=lambda entry: entry["path"])


def unique_object(pairs):
    result = {}
    for key, value in pairs:
        require(key not in result, "duplicate JSON key: " + key)
        result[key] = value
    return result


def read_json(path):
    require(real(path).st_size <= 64 * 1024 * 1024, "JSON exceeds 64 MiB")
    return json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=unique_object)


def catalog_locations(root, catalog_name, mount):
    catalog = read_json(root.joinpath(*relative(catalog_name).parts))
    require(isinstance(catalog, dict) and catalog.get("version") == 1 and
            isinstance(catalog.get("databases"), dict) and "default" in catalog["databases"], "unsupported catalog")
    mount = PurePosixPath(mount)
    require(mount.is_absolute() and ".." not in mount.parts and str(mount) != "/", "invalid state mount point")
    def location(value):
        require(isinstance(value, str) and value.startswith("/") and "\\" not in value and ":" not in value,
                "catalog location must be an absolute local path inside the state mount")
        path = PurePosixPath(value)
        require(".." not in path.parts and path != mount and mount in path.parents,
                "catalog location outside state mount: " + value)
        actual = root.joinpath(*path.relative_to(mount).parts)
        require(actual.exists(), "catalog location is missing from state: " + value)
        for parent in actual.parents:
            if parent == root:
                break
            real(parent, True)
        real(actual, actual.is_dir())
    for database in catalog["databases"].values():
        require(isinstance(database, dict) and isinstance(database.get("tables", {}), dict), "invalid database metadata")
        location(database["location"])
        for table in database.get("tables", {}).values():
            require(isinstance(table, dict) and isinstance(table.get("partitions", []), list), "invalid table metadata")
            location(table["location"])
            for partition in table.get("partitions", []):
                require(isinstance(partition, dict), "invalid partition metadata")
                location(partition["location"])


def sync_dir(path):
    if os.name != "nt":
        descriptor = os.open(path, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)


def copy_files(source, target, entries):
    for entry in entries:
        path = target.joinpath(*relative(entry["path"]).parts)
        if entry["type"] == "directory":
            path.mkdir(mode=0o700)
        else:
            original = source.joinpath(*relative(entry["path"]).parts)
            require(file_hash(original) == entry["sha256"], "source changed before copy")
            with original.open("rb") as reader, path.open("xb") as writer:
                if entry["size"]:
                    for block in iter(lambda: reader.read(1024 * 1024), b""):
                        writer.write(block)
                writer.flush()
                os.fsync(writer.fileno())
            require(file_hash(path) == entry["sha256"], "copied file checksum mismatch")
    # Children first: applying restrictive directory permissions cannot block copying.
    for entry in sorted(entries, key=lambda e: len(PurePosixPath(e["path"]).parts), reverse=True):
        path = target.joinpath(*relative(entry["path"]).parts)
        if entry["uid"] is not None and hasattr(os, "chown"):
            current = path.stat()
            if (current.st_uid, current.st_gid) != (entry["uid"], entry["gid"]):
                os.chown(path, entry["uid"], entry["gid"])
        os.chmod(path, entry["mode"])
        os.utime(path, ns=(entry["mtime_ns"], entry["mtime_ns"]))
        if entry["type"] == "directory":
            sync_dir(path)
    sync_dir(target)


@contextlib.contextmanager
def catalog_lock(state, catalog):
    path = state.joinpath(*relative(catalog + ".lock").parts)
    if not path.exists():
        yield
        return
    real(path)
    with path.open("rb") as stream:
        if os.name == "nt":
            import msvcrt
            msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(stream.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


def backup(state, destination, catalog="metastore.json", mount="/var/lib/hive", snapshot=False):
    state, destination = absolute(state), absolute(destination, False)
    disjoint(state, destination)
    require(not destination.exists(), "backup destination already exists")
    if snapshot:
        require(hasattr(os, "statvfs") and os.statvfs(state).f_flag & os.ST_RDONLY,
                "snapshot mode requires an OS-enforced read-only filesystem")
    with catalog_lock(state, catalog):
        catalog_locations(state, catalog, mount)
        entries = inventory(state)
        root = real(state, True)
        manifest = {"format": 1, "mount_point": mount, "catalog": catalog,
                    "root_mode": stat.S_IMODE(root.st_mode) & 0o777,
                    "root_uid": root.st_uid if hasattr(os, "chown") else None,
                    "root_gid": root.st_gid if hasattr(os, "chown") else None,
                    "entries": entries}
        destination.mkdir(mode=0o700)
        data = destination / "data"
        data.mkdir(mode=0o700)
        copy_files(state, data, entries)
        require(inventory(state) == entries, "state changed during backup; incomplete backup retained")
        with (destination / "manifest.json").open("x", encoding="utf-8") as output:
            json.dump(manifest, output, ensure_ascii=False, sort_keys=True, indent=2)
            output.write("\n")
            output.flush()
            os.fsync(output.fileno())
        sync_dir(destination)
        sync_dir(destination.parent)
    verify(destination)
    return manifest


def verify(destination):
    destination = absolute(destination)
    require({path.name for path in destination.iterdir()} == {"data", "manifest.json"}, "incomplete or unexpected backup contents")
    manifest = read_json(destination / "manifest.json")
    require(isinstance(manifest, dict) and manifest.get("format") == 1 and isinstance(manifest.get("entries"), list), "unsupported backup manifest")
    require(type(manifest.get("root_mode")) is int and 0 <= manifest["root_mode"] <= 0o777, "invalid root mode")
    for name in ["root_uid", "root_gid"]:
        require(name in manifest and (manifest[name] is None or type(manifest[name]) is int and manifest[name] >= 0), "invalid root ownership")
    seen = set()
    for entry in manifest["entries"]:
        path = str(relative(entry["path"]))
        require(path.casefold() not in seen, "duplicate/ambiguous manifest path")
        seen.add(path.casefold())
    require(inventory(destination / "data") == manifest["entries"], "backup metadata/content SHA-256 verification failed")
    catalog_locations(destination / "data", manifest["catalog"], manifest["mount_point"])
    return manifest


def restore(destination, state):
    destination, state = absolute(destination), absolute(state, False)
    disjoint(destination, state)
    require(not state.exists(), "restore requires a new, nonexistent state directory")
    manifest = verify(destination)
    state.mkdir(mode=0o700)
    copy_files(destination / "data", state, manifest["entries"])
    require(inventory(state) == manifest["entries"], "restored state verification failed")
    catalog_locations(state, manifest["catalog"], manifest["mount_point"])
    if manifest["root_uid"] is not None and hasattr(os, "chown"):
        os.chown(state, manifest["root_uid"], manifest["root_gid"])
    os.chmod(state, manifest["root_mode"])
    sync_dir(state)
    sync_dir(state.parent)
    return manifest


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    create = sub.add_parser("backup")
    create.add_argument("--state", required=True)
    create.add_argument("--backup", required=True)
    create.add_argument("--catalog", default="metastore.json")
    create.add_argument("--mount-point", default="/var/lib/hive")
    mode = create.add_mutually_exclusive_group(required=True)
    mode.add_argument("--services-stopped", action="store_true", help="attest that BOTH HS2 and HMS are stopped")
    mode.add_argument("--read-only-snapshot", action="store_true")
    check = sub.add_parser("verify")
    check.add_argument("--backup", required=True)
    recover = sub.add_parser("restore")
    recover.add_argument("--backup", required=True)
    recover.add_argument("--state", required=True)
    args = parser.parse_args(argv)
    try:
        if args.command == "backup":
            manifest = backup(args.state, args.backup, args.catalog, args.mount_point, args.read_only_snapshot)
        elif args.command == "verify":
            manifest = verify(args.backup)
        else:
            manifest = restore(args.backup, args.state)
        print(json.dumps({"status": "passed", "command": args.command,
                          "restore_mount_point": manifest["mount_point"],
                          "note": "Absolute catalog paths are unchanged. Mount restored state at this same container path; restore /run/hive secrets separately."}))
        return 0
    except (OSError, ValueError, KeyError, TypeError) as error:
        print("volume-backup: " + str(error), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
