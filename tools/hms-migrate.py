"""Export Apache HMS Binary Thrift metadata, plan, apply and verify Rust HMS.

Python 3.9+ standard library; requires adjacent linux-e2e.py for the bounded
BinaryProtocol codec. Export is read-only. Plan/verify never write to HMS.
Apply only creates missing objects, never alters, drops, copies or deletes data.
"""
import argparse
import base64
import copy
import hashlib
import importlib.util
import io
import json
import ntpath
import os
from pathlib import Path, PurePosixPath, PureWindowsPath
import posixpath
import re
import socket
import ssl
import sys
from urllib.parse import unquote, urlsplit


HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("migration_wire", HERE / "linux-e2e.py")
wire = importlib.util.module_from_spec(spec)
spec.loader.exec_module(wire)
FORMATS = {
    "TEXTFILE": ("org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe", "org.apache.hadoop.mapred.TextInputFormat",
                 "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat"),
    "ORC": ("org.apache.hadoop.hive.ql.io.orc.OrcSerde", "org.apache.hadoop.hive.ql.io.orc.OrcInputFormat",
            "org.apache.hadoop.hive.ql.io.orc.OrcOutputFormat"),
    "PARQUET": ("org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe",
                "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
                "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"),
}
TYPES = {"boolean", "tinyint", "smallint", "int", "bigint", "float", "double", "string"}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def canonical(item):
    return json.dumps(item, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def digest(item):
    return hashlib.sha256(canonical(item).encode()).hexdigest()


def new_json(path, item):
    with Path(path).open("x", encoding="utf-8") as stream:
        json.dump(item, stream, ensure_ascii=False, indent=2)
        stream.write("\n")


def seal(document):
    return dict(document, content_sha256=digest(document))


def load(path, kind):
    document = json.loads(Path(path).read_text(encoding="utf-8"))
    checksum = document.pop("content_sha256")
    require(digest(document) == checksum, "document integrity checksum mismatch")
    require(document.get("kind") == kind and document.get("version") == 1, "unsupported document type/version")
    return document, checksum


class HMS(wire.Client):
    def __init__(self, host, port, timeout=30, ca=None, cert=None, key=None):
        require(bool(cert) == bool(key), "TLS client certificate and key must be supplied together")
        require(not cert or ca, "client TLS identity requires a trusted server CA")
        self.socket = socket.create_connection((host, port), timeout=timeout)
        try:
            if ca:
                context = ssl.create_default_context(cafile=str(ca))
                if cert:
                    context.load_cert_chain(str(cert), str(key))
                self.socket = context.wrap_socket(self.socket, server_hostname=host)
            self.socket.settimeout(timeout)
            self.seq = 0
        except BaseException:
            self.socket.close()
            raise

    def rpc(self, method, fields, missing=False):
        reply = self.call(method, fields)
        if not reply:
            return None
        if 0 in reply:
            return reply[0]
        # Only the method's declared NoSuchObjectException is absence. Other
        # errors (including transport/auth failures) must never trigger create.
        absent_field = {"get_database": 1, "get_table": 2, "get_partition": 2}.get(method)
        if missing and absent_field is not None and set(reply) == {absent_field}:
            return None
        messages = []
        for item in reply.values():
            if item[0] == 12 and 1 in item[1] and item[1][1][0] == 11:
                messages.append(item[1][1][1].decode("utf-8", errors="replace"))
        raise RuntimeError(method + ": " + "; ".join(messages or ["declared HMS exception"]))


def raw_text(fields, key, default=""):
    if key not in fields:
        return default
    require(fields[key][0] == 11, "expected string field " + str(key))
    return fields[key][1].decode("utf-8")


def number(fields, key, default=0):
    if key not in fields:
        return default
    require(fields[key][0] in (2, 3, 6, 8, 10), "expected integer field " + str(key))
    return fields[key][1]


def object_fields(fields, key):
    require(key in fields and fields[key][0] == 12, "missing struct field " + str(key))
    return fields[key][1]


def items(fields, key, element):
    if key not in fields:
        return []
    kind, data = fields[key]
    require(kind == 15 and data[0] == element, "invalid list field " + str(key))
    return data[1]


def mapping(fields, key):
    if key not in fields:
        return {}
    kind, data = fields[key]
    require(kind == 13 and data[:2] == (11, 11), "expected string map")
    result = {}
    for key, val in data[2]:
        key, val = key.decode("utf-8"), val.decode("utf-8")
        require(key not in result, "duplicate map key")
        result[key] = val
    return result


def neutral(item):
    kind, data = item
    if kind in (2, 3, 6, 8, 10):
        return data in (0, -1)
    if kind == 11:
        return not data
    if kind == 12:
        return all(neutral(child) for child in data.values())
    if kind in (14, 15):
        return not data[1]
    if kind == 13:
        return not data[2]
    return False


def extras(fields, allowed, label):
    for key, item in fields.items():
        require(key in allowed or neutral(item), label + " has unsupported nonempty field " + str(key))


def identifier(name):
    require(bool(re.fullmatch(r"[a-z_][a-z0-9_]*", name)), "unsupported/case-changing identifier: " + name)
    return name


def location(raw):
    require(raw, "location must be explicit")
    uri = urlsplit(raw)
    require(not uri.username and not uri.password and not uri.query and not uri.fragment,
            "locations may not contain credentials, queries or fragments")
    if uri.scheme == "file":
        require(uri.netloc in ("", "localhost"), "remote file URI is unsupported")
        path = unquote(uri.path)
        if re.match(r"^/[A-Za-z]:/", path):
            path = path[1:]
        return local_location(path)
    if not uri.scheme or re.match(r"^[A-Za-z]:[/\\]", raw):
        return local_location(raw)
    return raw.rstrip("/")


def local_location(raw):
    # Metadata paths belong to the service host, never resolve them against the
    # migration client's cwd, filesystem or symlinks.
    if re.match(r"^[A-Za-z]:[/\\]", raw):
        return ntpath.normpath(raw)
    require(raw.startswith("/"), "local metadata location must be absolute")
    return posixpath.normpath(raw)


def pure_path(raw):
    return PureWindowsPath(raw) if re.match(r"^[A-Za-z]:[/\\]", raw) else PurePosixPath(raw)


def columns(fields, key):
    result = []
    for column in items(fields, key, 12):
        extras(column, {1, 2, 3}, "column")
        data_type = raw_text(column, 2).lower()
        data_type = "int" if data_type == "integer" else data_type
        require(data_type in TYPES, "unsupported column type: " + data_type)
        result.append({"name": identifier(raw_text(column, 1)), "type": data_type,
                       "comment": raw_text(column, 3)})
    require(len({column["name"] for column in result}) == len(result), "duplicate column name")
    return result


def descriptor(fields):
    extras(fields, {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12}, "storage descriptor")
    require(not number(fields, 5) and number(fields, 6, -1) <= 0,
            "compressed storage descriptors/bucketing unsupported")
    for key in (8, 9, 10, 11, 12):
        require(key not in fields or neutral(fields[key]), "bucket/sort/SD parameters/skew/subdirectories unsupported")
    serde = object_fields(fields, 7)
    extras(serde, {1, 2, 3}, "SerDe")
    triple = (raw_text(serde, 2), raw_text(fields, 3), raw_text(fields, 4))
    formats = [name for name, known in FORMATS.items() if known == triple]
    require(len(formats) == 1, "unknown or inconsistent SerDe/input/output classes")
    parameters = mapping(serde, 3)
    if parameters.get("serialization.format") == "1":
        parameters.pop("serialization.format")
    require(formats[0] == "TEXTFILE" or not parameters,
            "non-default ORC/Parquet SerDe parameters cannot round-trip")
    return {"columns": columns(fields, 1), "location": location(raw_text(fields, 2)),
            "format": formats[0], "serde_parameters": parameters}


def project(kind, raw):
    require(raw[0] == 12, "metadata must be a struct")
    f = raw[1]
    if kind == "database":
        extras(f, {1, 2, 3, 4, 6, 7, 8, 9, 10, 11}, "database")
        require(raw_text(f, 8, "hive") in ("", "hive"), "non-hive catalog unsupported")
        # Hive DatabaseType.NATIVE=1 is supported; REMOTE=2 is not.
        if 11 in f:
            require(number(f, 11) == 1, "remote database unsupported")
        external, managed = raw_text(f, 3), raw_text(f, 10)
        require(not external or not managed or location(external) == location(managed),
                "separate managed/external database roots cannot be represented")
        return {"name": identifier(raw_text(f, 1)), "description": raw_text(f, 2),
                "location": location(managed or external), "parameters": mapping(f, 4),
                "owner": raw_text(f, 6), "owner_type": number(f, 7, 1), "create_time": number(f, 9)}
    if kind == "table":
        extras(f, set(range(1, 10)) | {12, 17, 18, 19, 25}, "table")
        require(raw_text(f, 17, "hive") in ("", "hive") and number(f, 18, 1) == 1,
                "non-hive catalog/non-user table owner unsupported")
        require(number(f, 19, -1) <= 0, "transactional writeId unsupported")
        table_type = raw_text(f, 12)
        require(table_type in ("MANAGED_TABLE", "EXTERNAL_TABLE"), "view or unknown table type unsupported")
        sd = descriptor(object_fields(f, 7))
        parameters = mapping(f, 9)
        if parameters.get("serialization.format") == "1":
            parameters.pop("serialization.format")
        require(all(key.lower() != "transactional" or val.lower() == "false" for key, val in parameters.items()),
                "ACID tables unsupported")
        for key, val in sd["serde_parameters"].items():
            require(key not in parameters or parameters[key] == val, "table/SerDe property collision: " + key)
            parameters[key] = val
        sd["serde_parameters"] = {}
        if table_type == "EXTERNAL_TABLE":
            require(parameters.get("EXTERNAL", "TRUE").upper() == "TRUE", "inconsistent external property")
            parameters["EXTERNAL"] = "TRUE"
        return {"db": identifier(raw_text(f, 2)), "name": identifier(raw_text(f, 1)),
                "owner": raw_text(f, 3), "create_time": number(f, 4), "last_access_time": number(f, 5),
                "retention": number(f, 6), "storage": sd, "partition_keys": columns(f, 8),
                "parameters": parameters, "table_type": table_type}
    require(kind == "partition", "unknown metadata kind")
    extras(f, {1, 2, 3, 4, 5, 6, 7, 9, 10}, "partition")
    require(raw_text(f, 9, "hive") in ("", "hive") and number(f, 10, -1) <= 0,
            "non-hive catalog or transactional partition unsupported")
    sd = descriptor(object_fields(f, 6))
    return {"db": identifier(raw_text(f, 2)), "table": identifier(raw_text(f, 3)),
            "values": [item.decode("utf-8") for item in items(f, 1, 11)],
            "create_time": number(f, 4), "last_access_time": number(f, 5),
            "storage": sd, "parameters": mapping(f, 7)}


def pack(raw):
    return base64.b64encode(wire.encode(raw)).decode("ascii")


def unpack(encoded):
    binary = base64.b64decode(encoded, validate=True)
    require(len(binary) <= 1024 * 1024, "metadata object exceeds byte limit")
    decoder = object.__new__(wire.Client)
    decoder.budget = 1024 * 1024
    source = io.BytesIO(binary)
    decoder.socket = type("BufferSocket", (), {"recv": lambda self, n: source.read(n)})()
    raw = wire.object_value(decoder.decode(12))
    require(source.read() == b"", "trailing encoded metadata bytes")
    return raw


def identity(kind, model):
    if kind == "database":
        return model["name"]
    if kind == "table":
        return model["db"] + "." + model["name"]
    return model["db"] + "." + model["table"] + ":" + canonical(model["values"])


def export(client, databases, partition_limit=10000):
    require(0 < partition_limit < 32767, "partition limit must be 1..32766")
    records = []
    def capture(kind, raw):
        # Preserve the complete wire object even when the destination cannot
        # represent it. Unsupported content is rejected by offline planning.
        records.append({"kind": kind, "thrift_base64": pack(raw)})
    for name in sorted(set(databases)):
        identifier(name)
        capture("database", client.rpc("get_database", {1: wire.string(name)}))
        tables = client.rpc("get_all_tables", {1: wire.string(name)})
        require(tables[0] == 15 and tables[1][0] == 11, "invalid table listing")
        for table in sorted(item.decode("utf-8") for item in tables[1][1]):
            constraints = client.rpc("get_all_table_constraints", {1: wire.object_value({
                1: wire.string(name), 2: wire.string(table), 3: wire.string("hive")})})
            require(constraints[0] == 12 and neutral(constraints),
                    "table constraints are unsupported: " + name + "." + table)
            table_result = client.rpc("get_table_req", {1: wire.object_value({
                1: wire.string(name), 2: wire.string(table), 4: wire.string("hive"), 7: wire.value(2, 0)})})
            require(table_result[0] == 12, "invalid GetTableResult")
            capture("table", table_result[1][1])
            names = client.rpc("get_partition_names", {1: wire.string(name), 2: wire.string(table),
                                                       3: wire.value(6, partition_limit + 1)})
            require(names[0] == 15 and names[1][0] == 11, "invalid partition listing")
            require(len(names[1][1]) <= partition_limit, "partition listing exceeds explicit export limit")
            for partition in sorted(names[1][1]):
                capture("partition", client.rpc("get_partition_by_name", {
                    1: wire.string(name), 2: wire.string(table), 3: (11, partition)}))
    return {"kind": "hms_snapshot", "version": 1,
            "source_api": "Apache Hive 4.2.1 HMS unframed BinaryProtocol get_table_req and database/partition APIs",
            "records": records, "selected_databases": sorted(set(databases)),
            "consistency": "two equal full reads; not a transactional HMS snapshot"}


def wire_map(data):
    return (13, (11, 11, [(key.encode(), val.encode()) for key, val in sorted(data.items())]))


def wire_columns(data):
    return (15, (12, [{1: wire.string(column["name"]), 2: wire.string(column["type"]),
                       3: wire.string(column["comment"])} for column in data]))


def build_storage(sd, name, parameters=None):
    serde, input_format, output = FORMATS[sd["format"]]
    props = dict(sd["serde_parameters"])
    if sd["format"] == "TEXTFILE":
        for key, val in (parameters or {}).items():
            if key.startswith("serialization.") or key in {"field.delim", "collection.delim", "mapkey.delim", "escape.delim", "line.delim"}:
                props[key] = val
    props.setdefault("serialization.format", "1")
    return wire.object_value({1: wire_columns(sd["columns"]), 2: wire.string(sd["location"]),
        3: wire.string(input_format), 4: wire.string(output), 5: wire.value(2, 0), 6: wire.value(8, -1),
        7: wire.object_value({1: wire.string(name), 2: wire.string(serde), 3: wire_map(props)}),
        8: (15, (11, [])), 9: (15, (12, [])), 10: wire_map({}), 12: wire.value(2, 0)})


def build(kind, m, parent=None):
    if kind == "database":
        return wire.object_value({1: wire.string(m["name"]), 2: wire.string(m["description"]),
            3: wire.string(m["location"]), 4: wire_map(m["parameters"]), 6: wire.string(m["owner"]),
            7: wire.value(8, m["owner_type"]), 8: wire.string("hive"), 9: wire.value(8, m["create_time"])})
    if kind == "table":
        return wire.object_value({1: wire.string(m["name"]), 2: wire.string(m["db"]), 3: wire.string(m["owner"]),
            4: wire.value(8, m["create_time"]), 5: wire.value(8, m["last_access_time"]), 6: wire.value(8, m["retention"]),
            7: build_storage(m["storage"], m["name"], m["parameters"]), 8: wire_columns(m["partition_keys"]),
            9: wire_map(m["parameters"]), 12: wire.string(m["table_type"]), 14: wire.value(2, 0), 17: wire.string("hive")})
    return wire.object_value({1: (15, (11, [item.encode() for item in m["values"]])),
        2: wire.string(m["db"]), 3: wire.string(m["table"]), 4: wire.value(8, m["create_time"]),
        5: wire.value(8, m["last_access_time"]), 6: build_storage(m["storage"], m["table"], parent["parameters"]),
        7: wire_map(m["parameters"]), 9: wire.string("hive")})


def plan(snapshot, checksum, target_root, externalize=False, locations=()):
    root = pure_path(local_location(str(target_root)))
    records, changes, tables = [], [], {}
    def mapped(path):
        for old, new in locations:
            comparable_path, comparable_old = path.replace("\\", "/"), old.replace("\\", "/").rstrip("/")
            if re.match(r"^[A-Za-z]:/", comparable_old):
                matched_path, matched_old = comparable_path.lower(), comparable_old.lower()
            else:
                matched_path, matched_old = comparable_path, comparable_old
            if matched_path == matched_old or matched_path.startswith(matched_old + "/"):
                return location(new.rstrip("/\\") + comparable_path[len(comparable_old):])
        return path
    seen = set()
    for original in snapshot["records"]:
        kind = original["kind"]
        raw = unpack(original["thrift_base64"])
        model = project(kind, raw)
        key = kind + ":" + identity(kind, model)
        require(key not in seen, "duplicate snapshot object: " + key)
        seen.add(key)
        if kind == "database":
            old = model["location"]
            if "://" not in old:
                source = pure_path(old)
                require(root != source and source not in root.parents and root not in source.parents,
                        "target root must be disjoint from source database directories")
            model["location"] = str(root / model["name"])
            changes.append({"object": key, "change": "database_location", "from": old, "to": model["location"]})
        else:
            old_location = model["storage"]["location"]
            if "://" not in old_location:
                source = pure_path(old_location)
                require(root != source and source not in root.parents and root not in source.parents,
                        "target root must be disjoint from all source data directories")
            model["storage"]["location"] = mapped(old_location)
            if model["storage"]["location"] != old_location:
                changes.append({"object": key, "change": "data_location_alias", "from": old_location,
                                "to": model["storage"]["location"]})
            require("://" not in model["storage"]["location"] or model["storage"]["location"].startswith("webhdfs://"),
                    "map unsupported data location scheme to local/file or webhdfs: " + key)
            if kind == "table":
                if model["table_type"] == "MANAGED_TABLE":
                    require(externalize, "managed source table needs explicit --externalize-managed: " + key)
                    model["table_type"] = "EXTERNAL_TABLE"
                    model["parameters"]["EXTERNAL"] = "TRUE"
                    changes.append({"object": key, "change": "MANAGED_TABLE_to_EXTERNAL_TABLE",
                                    "reason": "Rust managed tables cannot adopt existing locations; data ownership remains external"})
                tables[(model["db"], model["name"])] = model
            else:
                parent = tables.get((model["db"], model["table"]))
                require(parent is not None, "partition appears before its table")
                require(model["storage"]["columns"] == parent["storage"]["columns"] and
                        model["storage"]["format"] == parent["storage"]["format"], "partition schema/format differs from table")
                require(len(model["values"]) == len(parent["partition_keys"]), "partition key/value arity differs")
                # Partition-specific SerDe changes must be rejected before they
                # are normalized away by the Rust metadata representation.
                serde_params = descriptor(object_fields(raw[1], 6))["serde_parameters"]
                expected_serde = {prop: val for prop, val in parent["parameters"].items()
                                  if prop.startswith("serialization.") or prop in {
                                      "field.delim", "collection.delim", "mapkey.delim", "escape.delim", "line.delim"}}
                expected_serde.pop("serialization.format", None)
                require(serde_params == expected_serde, "partition-specific SerDe properties differ from table")
        # Reconstruct supported wire metadata; verify its semantic projection is
        # stable before any destination writes.
        parent = tables.get((model.get("db"), model.get("table")))
        wire_value = build(kind, model, parent)
        require(project(kind, wire_value) == model, "metadata cannot round-trip through supported HMS fields: " + key)
        records.append({"kind": kind, "identity": identity(kind, model), "model": model,
                        "thrift_base64": pack(wire_value), "sha256": digest(model)})
    require(records, "snapshot is empty")
    return {"kind": "hms_migration_plan", "version": 1, "snapshot_sha256": checksum, "target_root": str(root),
            "changes": changes, "records": records, "data_policy": "register external locations; no data copy/delete/drop/alter",
            "normalizations": ["default/empty operational fields", "file URI/local absolute path",
                               "SerDe name is informational", "merge nonconflicting table/SerDe properties",
                               "server-generated table ID is not portable"]}


def lookup(client, record):
    m, kind = record["model"], record["kind"]
    if kind == "database":
        return client.rpc("get_database", {1: wire.string(m["name"])}, missing=True)
    if kind == "table":
        return client.rpc("get_table", {1: wire.string(m["db"]), 2: wire.string(m["name"])}, missing=True)
    return client.rpc("get_partition", {1: wire.string(m["db"]), 2: wire.string(m["table"]),
                                       3: (15, (11, [item.encode() for item in m["values"]]))}, missing=True)


def validate_plan(document):
    seen = set()
    for record in document["records"]:
        require(record["kind"] + ":" + record["identity"] not in seen, "duplicate plan identity")
        seen.add(record["kind"] + ":" + record["identity"])
        require(digest(record["model"]) == record["sha256"], "plan model hash mismatch")
        require(project(record["kind"], unpack(record["thrift_base64"])) == record["model"], "plan wire/model mismatch")
        require(record["identity"] == identity(record["kind"], record["model"]), "plan identity mismatch")
        if record["kind"] == "database":
            require(record["model"]["location"] == str(pure_path(document["target_root"]) / record["model"]["name"]),
                    "database destination escapes the planned root")
        if record["kind"] == "table":
            require(record["model"]["table_type"] == "EXTERNAL_TABLE", "only external metadata registration is permitted")


def apply(client, document, checksum, journal_path=None, verify_only=False, stop_after=None):
    validate_plan(document)
    journal = None
    if not verify_only:
        path = Path(journal_path)
        if path.exists():
            binary = path.read_bytes()
            complete = binary[:binary.rfind(b"\n") + 1]
            lines = [json.loads(line) for line in complete.decode("utf-8").splitlines()]
            require(lines and lines[0] == {"plan_sha256": checksum, "version": 1}, "journal belongs to another plan")
            if complete != binary:
                # A process can die during the last append. Recover only that
                # incomplete final line, after authenticating the plan header.
                with path.open("r+b") as stream:
                    stream.truncate(len(complete))
                    stream.flush()
                    os.fsync(stream.fileno())
        else:
            with path.open("x", encoding="utf-8") as stream:
                stream.write(canonical({"plan_sha256": checksum, "version": 1}) + "\n")
                stream.flush()
                os.fsync(stream.fileno())
        journal = path.open("a", encoding="utf-8")
    results = []
    def append(entry):
        results.append(entry)
        if journal:
            journal.write(canonical(entry) + "\n")
            journal.flush()
            os.fsync(journal.fileno())
    try:
        # Fail on all currently existing conflicts before creating anything.
        for record in document["records"]:
            current = lookup(client, record)
            if current is not None:
                require(project(record["kind"], current) == record["model"], "destination conflict: " + record["identity"])
        for record in document["records"]:
            current = lookup(client, record)
            action = "verified_existing"
            if current is None:
                require(not verify_only, "destination object missing: " + record["identity"])
                if stop_after is not None and len(results) >= stop_after:
                    raise RuntimeError("injected interruption after verified objects")
                append({"identity": record["identity"], "kind": record["kind"], "action": "create_intent"})
                method = {"database": "create_database", "table": "create_table", "partition": "add_partition"}[record["kind"]]
                client.rpc(method, {1: unpack(record["thrift_base64"])})
                current = lookup(client, record)
                action = "created_and_verified"
            require(current is not None and project(record["kind"], current) == record["model"],
                    "strict destination verification failed: " + record["identity"])
            append({"identity": record["identity"], "kind": record["kind"], "action": action,
                    "sha256": record["sha256"]})
        return {"status": "passed", "objects": [entry for entry in results if entry["action"] != "create_intent"]}
    finally:
        if journal:
            journal.close()


def endpoint(parser, prefix):
    parser.add_argument("--" + prefix + "-host", default="127.0.0.1")
    parser.add_argument("--" + prefix + "-port", type=int, required=True)
    for option in ("ca", "cert", "key"):
        parser.add_argument("--" + prefix + "-" + option, type=Path)


def connect(args, prefix):
    return HMS(getattr(args, prefix + "_host"), getattr(args, prefix + "_port"),
               ca=getattr(args, prefix + "_ca"), cert=getattr(args, prefix + "_cert"), key=getattr(args, prefix + "_key"))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    export_parser = sub.add_parser("export", help="read explicitly selected databases twice and seal a new snapshot")
    endpoint(export_parser, "source")
    export_parser.add_argument("--database", action="append", required=True)
    export_parser.add_argument("--partition-limit", type=int, default=10000)
    export_parser.add_argument("--output", type=Path, required=True)
    plan_parser = sub.add_parser("plan", help="validate an offline snapshot and produce a reviewable new plan")
    plan_parser.add_argument("--snapshot", type=Path, required=True)
    plan_parser.add_argument("--target-root", required=True)
    plan_parser.add_argument("--externalize-managed", action="store_true")
    plan_parser.add_argument("--location-map", action="append", default=[], metavar="OLD=NEW")
    plan_parser.add_argument("--output", type=Path, required=True)
    for command in ("apply", "verify"):
        action = sub.add_parser(command)
        endpoint(action, "target")
        action.add_argument("--plan", type=Path, required=True)
        if command == "apply":
            action.add_argument("--journal", type=Path, required=True)
    args = parser.parse_args()
    client = None
    try:
        if args.command == "export":
            require(not args.output.exists(), "output already exists")
            client = connect(args, "source")
            snapshot = export(client, args.database, args.partition_limit)
            require(snapshot == export(client, args.database, args.partition_limit),
                    "source metadata changed between full reads; retry after quiescing metadata writes")
            new_json(args.output, seal(snapshot))
            result = {"status": "passed", "snapshot_sha256": digest(snapshot), "objects": len(snapshot["records"])}
        elif args.command == "plan":
            snapshot, checksum = load(args.snapshot, "hms_snapshot")
            mappings = []
            for item in args.location_map:
                require("=" in item, "location map requires OLD=NEW")
                old, new = item.split("=", 1)
                mappings.append((location(old), location(new)))
            mappings.sort(key=lambda pair: len(pair[0]), reverse=True)
            document = plan(snapshot, checksum, args.target_root, args.externalize_managed, mappings)
            new_json(args.output, seal(document))
            result = {"status": "passed", "plan_sha256": digest(document), "objects": len(document["records"]),
                      "changes": document["changes"]}
        else:
            document, checksum = load(args.plan, "hms_migration_plan")
            client = connect(args, "target")
            result = apply(client, document, checksum, getattr(args, "journal", None), args.command == "verify")
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0
    except Exception as error:
        print(json.dumps({"status": "failed", "error": str(error)}, ensure_ascii=False, indent=2))
        return 1
    finally:
        if client:
            client.close()


if __name__ == "__main__":
    sys.exit(main())
