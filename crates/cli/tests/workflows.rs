use std::{
    fs,
    io::Write,
    path::{Path, PathBuf},
    process::{Command, Output, Stdio},
};

struct Hive {
    root: tempfile::TempDir,
}

impl Hive {
    fn new() -> Self {
        Self {
            root: tempfile::tempdir().expect("isolated CLI workflow"),
        }
    }

    fn path(&self, name: &str) -> PathBuf {
        self.root.path().join(name)
    }

    fn command(&self) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_hive"));
        command
            .arg("--warehouse")
            .arg(self.path("warehouse"))
            .arg("--metastore")
            .arg(self.path("metastore.json"))
            .args(["--user", "workflow"]);
        command
    }

    fn sql(&self, sql: &str) -> String {
        success(
            self.command()
                .args(["-e", sql])
                .output()
                .expect("start Hive CLI"),
        )
    }

    fn fails(&self, sql: &str) -> String {
        let output = self
            .command()
            .args(["-e", sql])
            .output()
            .expect("start failing Hive CLI");
        assert!(
            !output.status.success(),
            "statement unexpectedly succeeded: {sql}"
        );
        let error = String::from_utf8(output.stderr).expect("UTF-8 error");
        assert!(!error.trim().is_empty(), "failure must explain the error");
        error
    }
}

fn success(output: Output) -> String {
    assert!(
        output.status.success(),
        "CLI failed with {}\nstdout {}\nstderr {}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).expect("UTF-8 results")
}

fn location(path: &Path) -> String {
    path.to_string_lossy()
        .replace('\\', "/")
        .replace('\'', "''")
}

#[test]
fn script_file_stdin_and_xml_configuration_reach_the_same_catalog() {
    let hive = Hive::new();
    let script = hive.path("setup.sql");
    fs::write(
        &script,
        "-- a semicolon in a comment ;\nCREATE DATABASE workflow; USE workflow;\n\
         /* a second comment ; */ CREATE TABLE messages (id INT, body STRING);\n\
         INSERT INTO messages VALUES (1, 'ready;still'), (2, 'it''s done');\n",
    )
    .unwrap();
    assert_eq!(
        success(hive.command().arg("-f").arg(script).output().unwrap()),
        ""
    );

    let config = hive.path("hive-site.xml");
    let xml_escape = |value: &str| value.replace('&', "&amp;").replace('<', "&lt;");
    fs::write(
        &config,
        format!(
            "<configuration>\
             <property><name>hive.metastore.warehouse.dir</name><value>{}</value></property>\
             <property><name>hive.rust.metastore.path</name><value>{}</value></property>\
             <property><name>hive.cli.print.header</name><value>true</value></property>\
             </configuration>",
            xml_escape(&hive.path("warehouse").to_string_lossy()),
            xml_escape(&hive.path("metastore.json").to_string_lossy())
        ),
    )
    .unwrap();
    let mut process = Command::new(env!("CARGO_BIN_EXE_hive"))
        .arg("--config")
        .arg(&config)
        .args(["--database", "workflow"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    process
        .stdin
        .take()
        .unwrap()
        .write_all(b"SELECT id, body FROM messages ORDER BY id;\n")
        .unwrap();
    assert_eq!(
        success(process.wait_with_output().unwrap()),
        "id\tbody\n1\tready;still\n2\tit's done\n"
    );
    assert_eq!(
        success(
            Command::new(env!("CARGO_BIN_EXE_hive"))
                .arg("--config")
                .arg(config)
                .args([
                    "--hiveconf",
                    "hive.cli.print.header=false",
                    "-e",
                    "SELECT body FROM workflow.messages WHERE id = 2;"
                ])
                .output()
                .unwrap()
        ),
        "it's done\n"
    );
    hive.fails("INSERT INTO workflow.messages VALUES (3, 'uncommitted'); SELECT FROM;");
    assert_eq!(hive.sql("SELECT COUNT(*) FROM workflow.messages;"), "2\n");
}

#[test]
fn grouped_aggregates_nulls_alias_order_and_limit_work_through_cli() {
    let hive = Hive::new();
    hive.sql(
        "CREATE TABLE measurements (kind STRING, amount INT);\
         INSERT INTO measurements VALUES\
         ('a', 2), ('a', 4), ('a', NULL), ('b', 10), ('b', NULL), ('c', NULL), ('skip', 99);",
    );
    assert_eq!(
        hive.sql(
            "SELECT kind AS category, COUNT(*) AS n, COUNT(amount), SUM(amount),\
             AVG(amount), MIN(amount), MAX(amount) FROM measurements \
             WHERE kind <> 'skip' AND (amount >= 2 OR amount IS NULL)\
             GROUP BY kind ORDER BY n DESC, category ASC LIMIT 2;"
        ),
        "a\t3\t2\t6\t3\t2\t4\nb\t2\t1\t10\t10\t10\t10\n"
    );
    assert_eq!(
        hive.sql(
            "SELECT COUNT(*), COUNT(amount), SUM(amount), AVG(amount), MIN(amount), MAX(amount)\
             FROM measurements WHERE kind = 'c';"
        ),
        "1\t0\tNULL\tNULL\tNULL\tNULL\n"
    );
    assert_eq!(
        hive.sql("SELECT COUNT(*) FROM measurements WHERE amount = NULL;"),
        "0\n"
    );
}

#[test]
fn static_multiple_partition_keys_support_alter_insert_and_filtering() {
    let hive = Hive::new();
    hive.sql(
        "CREATE TABLE events (id INT) PARTITIONED BY (day STRING, region STRING);\
         ALTER TABLE events ADD PARTITION (region = 'eu', day = '2026-12-18');\
         INSERT INTO events PARTITION (region = 'cn', day = '2026-12-17') VALUES (1), (2);\
         INSERT INTO events PARTITION (day = '2026-12-18', region = 'eu') VALUES (3);",
    );
    assert_eq!(
        hive.sql("SHOW PARTITIONS events;"),
        "day=2026-12-17/region=cn\nday=2026-12-18/region=eu\n"
    );
    assert_eq!(
        hive.sql("SELECT id, day, region FROM events WHERE region = 'cn' AND id >= 2;"),
        "2\t2026-12-17\tcn\n"
    );
}

#[test]
fn partition_pruning_avoids_opening_missing_external_locations() {
    let hive = Hive::new();
    let present = hive.path("present");
    fs::create_dir(&present).unwrap();
    fs::write(present.join("part-00000"), "7\n").unwrap();
    let missing = hive.path("missing");
    hive.sql(&format!(
        "CREATE EXTERNAL TABLE remote_events (id INT) PARTITIONED BY (day STRING, region STRING)\
         STORED AS TEXTFILE LOCATION '{}';\
         ALTER TABLE remote_events ADD PARTITION (day = 'today', region = 'cn') LOCATION '{}';\
         ALTER TABLE remote_events ADD PARTITION (day = 'tomorrow', region = 'missing') LOCATION '{}';",
        location(&hive.path("external")),
        location(&present),
        location(&missing)
    ));
    assert!(!missing.exists());
    assert_eq!(
        hive.sql("SELECT id, day FROM remote_events WHERE region = 'cn' AND id >= 1;"),
        "7\ttoday\n"
    );
    hive.fails("SELECT id FROM remote_events WHERE region = 'missing';");
    hive.sql("DROP TABLE remote_events;");
    assert_eq!(
        fs::read_to_string(present.join("part-00000")).unwrap(),
        "7\n"
    );
}

#[test]
fn self_overwrite_and_failed_midstream_writes_preserve_committed_rows() {
    let hive = Hive::new();
    hive.sql(
        "CREATE TABLE numbers (id INT); INSERT INTO numbers VALUES (1), (2), (3);\
         INSERT OVERWRITE TABLE numbers SELECT id FROM numbers WHERE id >= 2;",
    );
    assert_eq!(hive.sql("SELECT id FROM numbers ORDER BY id;"), "2\n3\n");
    for statement in [
        "INSERT INTO numbers VALUES (4), (2147483648);",
        "INSERT OVERWRITE TABLE numbers VALUES (4), (2147483648);",
    ] {
        assert!(hive.fails(statement).contains("out of range"));
        assert_eq!(hive.sql("SELECT id FROM numbers ORDER BY id;"), "2\n3\n");
    }
    hive.sql("CREATE TABLE source_numbers (id BIGINT); INSERT INTO source_numbers VALUES (4), (2147483648);");
    assert!(
        hive.fails("INSERT OVERWRITE TABLE numbers SELECT id FROM source_numbers;")
            .contains("out of range")
    );
    assert_eq!(hive.sql("SELECT id FROM numbers ORDER BY id;"), "2\n3\n");
}

#[test]
fn columnar_static_partitions_are_isolated_across_append_overwrite_and_failure() {
    for format in ["ORC", "PARQUET"] {
        let hive = Hive::new();
        hive.sql(&format!(
            "CREATE TABLE events (id INT, label STRING) PARTITIONED BY (day STRING) STORED AS {format};
             ALTER TABLE events ADD PARTITION (day='a');
             INSERT INTO events PARTITION (day='a') VALUES (1,'上海'),(2,NULL);
             INSERT INTO events PARTITION (day='a') VALUES (3,'later');
             INSERT INTO events PARTITION (day='b') SELECT id, label FROM events WHERE day='a' AND id=1;
             INSERT OVERWRITE TABLE events PARTITION (day='a') SELECT id, label FROM events
                 WHERE day='a' AND id>=2;"
        ));
        for part in ["a", "c"] {
            let error = hive.fails(&format!(
                "INSERT INTO events PARTITION (day='{part}') VALUES (4,'lost'),(2147483648,NULL)"
            ));
            assert!(error.contains("out of range"), "{error}");
        }
        assert_eq!(hive.sql("SHOW PARTITIONS events"), "day=a\nday=b\n");
        assert_eq!(
            hive.sql("SELECT * FROM events ORDER BY id"),
            "1\t上海\tb\n2\tNULL\ta\n3\tlater\ta\n"
        );
        hive.sql("DROP TABLE events");
    }
}

#[test]
fn new_partition_never_overwrites_an_existing_file() {
    let hive = Hive::new();
    hive.sql(
        "CREATE TABLE events (id INT) PARTITIONED BY (region STRING);
              INSERT INTO events PARTITION (region='eu') VALUES (7);",
    );
    let metadata: serde_json::Value =
        serde_json::from_slice(&fs::read(hive.path("metastore.json")).unwrap()).unwrap();
    let root = PathBuf::from(
        metadata["databases"]["default"]["tables"]["events"]["location"]
            .as_str()
            .unwrap(),
    );
    let unregistered = root.join("region=other");
    fs::create_dir(&unregistered).unwrap();
    let file = unregistered.join("data.tsv");
    fs::write(&file, "original\n").unwrap();
    hive.fails("INSERT OVERWRITE TABLE events PARTITION (region='other') VALUES (1)");
    hive.fails("ALTER TABLE events ADD PARTITION (region='other')");
    if root.join("region=EU").exists() {
        hive.fails("INSERT INTO events PARTITION (region='EU') VALUES (2)");
    }
    assert_eq!(hive.sql("SELECT * FROM events"), "7\teu\n");
    hive.sql("DROP TABLE events");
    assert_eq!(fs::read_to_string(file).unwrap(), "original\n");
}

#[test]
fn inconsistent_managed_partition_metadata_blocks_drop() {
    let hive = Hive::new();
    hive.sql(
        "CREATE TABLE events (id INT) PARTITIONED BY (region STRING);
              INSERT INTO events PARTITION (region='eu') VALUES (7);",
    );
    let catalog = hive.path("metastore.json");
    let mut metadata: serde_json::Value =
        serde_json::from_slice(&fs::read(&catalog).unwrap()).unwrap();
    let partition = &mut metadata["databases"]["default"]["tables"]["events"]["partitions"][0];
    let original = PathBuf::from(partition["location"].as_str().unwrap()).join("data.tsv");
    partition["location"] = serde_json::json!(hive.path("elsewhere"));
    fs::write(catalog, serde_json::to_vec(&metadata).unwrap()).unwrap();
    assert!(
        hive.fails("DROP TABLE events")
            .contains("invalid managed partition location")
    );
    assert_eq!(fs::read_to_string(original).unwrap(), "7\n");
}

#[test]
fn derived_tables_preserve_types_and_nested_query_scope() {
    let hive = Hive::new();
    hive.sql("CREATE TABLE t (id INT,k STRING); INSERT INTO t VALUES (2,'b'),(3,'a'),(1,'a')");
    assert_eq!(
        hive.sql(
            "SELECT q.k, sum(q.id) FROM (SELECT id,k FROM t WHERE id<3) q GROUP BY q.k ORDER BY q.k"
        ),
        "a\t1\nb\t2\n"
    );
    assert_eq!(
        hive.sql("SELECT q.x FROM (SELECT a.id AS x FROM (SELECT 42 AS id) a) AS q"),
        "42\n"
    );
    assert_eq!(
        hive.sql("SELECT count(*) FROM (SELECT id FROM t WHERE id>3) q"),
        "0\n"
    );
    hive.fails("SELECT q.id FROM (SELECT k FROM t) q");
    hive.fails("SELECT * FROM (SELECT id,id FROM t) q");
    hive.fails("SELECT * FROM (DROP TABLE t) q");
    assert_eq!(hive.sql("SELECT count(*) FROM t"), "3\n");
}

#[test]
fn dynamic_partition_insert_truncate_drop_and_late_error_rollback() {
    for format in ["ORC", "PARQUET", "TEXTFILE"] {
        let hive = Hive::new();
        hive.sql(&format!(
            "CREATE TABLE src (id BIGINT, region STRING);
            INSERT INTO src VALUES (1,'a'),(2,'b'),(3,'a');
            CREATE TABLE dst (id INT) PARTITIONED BY (dt INT, region STRING) STORED AS {format};
            INSERT INTO TABLE dst PARTITION(dt=1,region) SELECT id, region FROM src;
            INSERT INTO TABLE dst PARTITION(dt,region) SELECT id, dt, region FROM dst WHERE id=1;"
        ));
        assert_eq!(
            hive.sql("SELECT * FROM dst ORDER BY id"),
            "1\t1\ta\n1\t1\ta\n2\t1\tb\n3\t1\ta\n"
        );
        hive.sql("INSERT INTO src VALUES (2147483648,'z');");
        hive.fails("INSERT OVERWRITE TABLE dst PARTITION(dt=1,region) SELECT id,region FROM src");
        assert_eq!(hive.sql("SELECT COUNT(*) FROM dst"), "4\n");
        assert_eq!(
            hive.sql("SHOW PARTITIONS dst"),
            "dt=1/region=a\ndt=1/region=b\n"
        );
        hive.fails("INSERT INTO dst PARTITION(region,dt=1) SELECT id,region FROM src");
        hive.fails("INSERT INTO dst PARTITION(dt=1,region) SELECT id FROM src");
        hive.sql(
            "TRUNCATE TABLE dst PARTITION(dt=1, region='b');
            ALTER TABLE dst DROP PARTITION(dt=1,region='b');
            ALTER TABLE dst DROP IF EXISTS PARTITION(dt=1,region='b')",
        );
        assert_eq!(hive.sql("SELECT COUNT(*) FROM dst"), "3\n");
        hive.sql("TRUNCATE TABLE dst");
        assert_eq!(hive.sql("SELECT COUNT(*) FROM dst"), "0\n");
        assert_eq!(hive.sql("SHOW PARTITIONS dst"), "dt=1/region=a\n");
    }
}

#[test]
fn concurrent_cli_processes_append_without_lost_or_duplicate_rows() {
    let hive = Hive::new();
    hive.sql("CREATE TABLE concurrent_rows (id INT);");
    let mut children = Vec::new();
    for writer in 0..8 {
        let sql = (0..3)
            .map(|row| format!("INSERT INTO concurrent_rows VALUES ({});", writer * 3 + row))
            .collect::<String>();
        children.push(
            hive.command()
                .args(["-e", &sql])
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .expect("start concurrent writer"),
        );
    }
    for child in children {
        assert_eq!(success(child.wait_with_output().unwrap()), "");
    }
    let expected = (0..24).map(|id| format!("{id}\n")).collect::<String>();
    assert_eq!(
        hive.sql("SELECT id FROM concurrent_rows ORDER BY id;"),
        expected
    );
}

#[test]
fn drop_and_recreate_use_fresh_storage_even_when_unowned_files_remain() {
    let hive = Hive::new();
    hive.sql("CREATE TABLE reused (id INT); INSERT INTO reused VALUES (99);");
    let metadata: serde_json::Value =
        serde_json::from_slice(&fs::read(hive.path("metastore.json")).unwrap()).unwrap();
    let old_location = PathBuf::from(
        metadata["databases"]["default"]["tables"]["reused"]["location"]
            .as_str()
            .unwrap(),
    );
    let unrelated = old_location.join("keep.txt");
    fs::write(&unrelated, "unowned file").unwrap();
    hive.sql("DROP TABLE reused; CREATE TABLE reused (id INT);");
    assert_eq!(hive.sql("SELECT COUNT(*) FROM reused;"), "0\n");
    hive.sql("INSERT INTO reused VALUES (7);");
    assert_eq!(hive.sql("SELECT id FROM reused;"), "7\n");
    assert_eq!(fs::read_to_string(unrelated).unwrap(), "unowned file");
    assert!(!old_location.join("data.tsv").exists());
}

#[test]
fn joins_preserve_multiplicity_and_apply_where_after_null_extension() {
    let hive = Hive::new();
    hive.sql(
        "CREATE TABLE users (id INT, name STRING);
              CREATE TABLE sales (id INT, amount INT);
              INSERT INTO users VALUES (1,'a'),(2,'b'),(NULL,'c');
              INSERT INTO sales VALUES (1,8),(1,5),(NULL,21);",
    );
    assert_eq!(
        hive.sql(
            "SELECT u.name, count(s.id) AS n, sum(s.amount)
                         FROM users u LEFT JOIN sales s ON s.id = u.id
                         GROUP BY u.name ORDER BY n DESC, u.name"
        ),
        "a\t2\t13\nb\t0\tNULL\nc\t0\tNULL\n"
    );
    assert_eq!(
        hive.sql(
            "SELECT u.* FROM users u LEFT OUTER JOIN sales s ON u.id=s.id
                         WHERE s.id IS NULL ORDER BY name"
        ),
        "2\tb\nNULL\tc\n"
    );
    assert_eq!(
        hive.sql("SELECT DISTINCT u.name FROM users u JOIN sales s ON u.id=s.id"),
        "a\n"
    );
    assert!(
        hive.fails("SELECT id FROM users u JOIN sales s ON s.id=u.id")
            .contains("ambiguous")
    );
    assert_eq!(
        hive.sql("SELECT 1, NULL, 'ready' AS state"),
        "1\tNULL\tready\n"
    );
}
