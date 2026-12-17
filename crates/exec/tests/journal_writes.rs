//! Verify every managed write entry point uses the recoverable publication path.
use hive_exec::Session;
use hive_sql::Value;
use std::{fs, path::Path};

fn execute(engine: &mut Session, sql: &str) -> Vec<Vec<Value>> {
    let mut rows = vec![];
    engine
        .execute(sql, &mut |_, row| {
            if let Some(row) = row {
                rows.push(row.to_vec())
            }
            Ok(())
        })
        .unwrap();
    rows
}
fn marker(path: &Path) -> String {
    fs::read_to_string(path)
        .unwrap()
        .lines()
        .find(|line| line.trim_start().starts_with("\"file_commit\":"))
        .unwrap()
        .to_owned()
}
fn write(engine: &mut Session, path: &Path, sql: &str) {
    let before = marker(path);
    execute(engine, sql);
    assert_ne!(
        marker(path),
        before,
        "statement bypassed the durable file journal: {sql}"
    );
    let mut journal = path.as_os_str().to_os_string();
    journal.push(".managed-journal.json");
    assert!(!Path::new(&journal).exists());
}

#[test]
fn ordinary_and_static_partition_writes_publish_through_the_journal() {
    let dir = tempfile::tempdir().unwrap();
    let warehouse = dir.path().join("warehouse");
    let catalog = dir.path().join("catalog.json");
    let mut engine = Session::new(warehouse.clone(), catalog.clone(), "test".into());
    execute(&mut engine, "CREATE TABLE plain (id INT, payload STRING)");
    write(&mut engine, &catalog, "INSERT INTO plain VALUES (1,'one')");
    write(&mut engine, &catalog, "INSERT INTO plain VALUES (2,'two')");
    write(
        &mut engine,
        &catalog,
        "INSERT OVERWRITE TABLE plain SELECT id,payload FROM plain",
    );
    assert_eq!(
        execute(&mut engine, "SELECT id FROM plain ORDER BY id"),
        vec![vec![Value::Integer(1)], vec![Value::Integer(2)]]
    );
    let before = marker(&catalog);
    assert!(
        engine
            .execute(
                "INSERT OVERWRITE TABLE plain VALUES ('invalid','bad')",
                &mut |_, _| Ok(())
            )
            .is_err()
    );
    assert_eq!(marker(&catalog), before);
    assert_eq!(
        execute(&mut engine, "SELECT id FROM plain ORDER BY id"),
        vec![vec![Value::Integer(1)], vec![Value::Integer(2)]]
    );
    execute(
        &mut engine,
        "CREATE TABLE parts (id INT,payload STRING) PARTITIONED BY(day STRING)",
    );
    write(
        &mut engine,
        &catalog,
        "INSERT INTO parts PARTITION(day='a') VALUES (3,'three')",
    );
    write(
        &mut engine,
        &catalog,
        "INSERT INTO parts PARTITION(day='a') SELECT id,payload FROM plain",
    );
    write(
        &mut engine,
        &catalog,
        "INSERT OVERWRITE TABLE parts PARTITION(day='a') VALUES (4,'four')",
    );
    write(
        &mut engine,
        &catalog,
        "INSERT INTO parts PARTITION(day='b') SELECT id,payload FROM parts WHERE day='a'",
    );
    // Reopening also exercises the same lock-and-recovery path used by services.
    drop(engine);
    let mut engine = Session::new(warehouse, catalog.clone(), "test".into());
    assert_eq!(
        execute(&mut engine, "SELECT id,day FROM parts ORDER BY day"),
        vec![
            vec![Value::Integer(4), Value::String("a".into())],
            vec![Value::Integer(4), Value::String("b".into())]
        ]
    );
    write(
        &mut engine,
        &catalog,
        "TRUNCATE TABLE parts PARTITION(day='a')",
    );
    assert_eq!(
        execute(&mut engine, "SELECT id,day FROM parts"),
        vec![vec![Value::Integer(4), Value::String("b".into())]]
    );
    write(&mut engine, &catalog, "TRUNCATE TABLE parts");
    write(&mut engine, &catalog, "TRUNCATE TABLE plain");
    assert!(execute(&mut engine, "SELECT id FROM parts").is_empty());
    assert!(execute(&mut engine, "SELECT id FROM plain").is_empty());
}

#[test]
fn dynamic_overwrite_and_failed_new_static_partition_preserve_existing_data() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = dir.path().join("catalog.json");
    let mut engine = Session::new(dir.path().join("warehouse"), catalog.clone(), "test".into());
    execute(
        &mut engine,
        "CREATE TABLE source (id INT,payload STRING,day STRING)",
    );
    execute(
        &mut engine,
        "CREATE TABLE parts (id INT,payload STRING) PARTITIONED BY(day STRING)",
    );
    write(
        &mut engine,
        &catalog,
        "INSERT INTO source VALUES (1,'one','a'),(2,'two','b')",
    );
    write(
        &mut engine,
        &catalog,
        "INSERT INTO parts PARTITION(day) SELECT id,payload,day FROM source",
    );
    write(
        &mut engine,
        &catalog,
        "INSERT OVERWRITE TABLE parts PARTITION(day) SELECT id,payload,day FROM source",
    );
    let before = marker(&catalog);
    assert!(
        engine
            .execute(
                "INSERT INTO parts PARTITION(day='new') VALUES ('invalid','bad')",
                &mut |_, _| Ok(())
            )
            .is_err()
    );
    assert_eq!(marker(&catalog), before);
    assert_eq!(
        execute(&mut engine, "SHOW PARTITIONS parts"),
        vec![
            vec![Value::String("day=a".into())],
            vec![Value::String("day=b".into())]
        ]
    );
    write(
        &mut engine,
        &catalog,
        "INSERT INTO parts PARTITION(day='new') VALUES (3,'three')",
    );
    assert_eq!(
        execute(&mut engine, "SELECT id FROM parts ORDER BY id"),
        vec![
            vec![Value::Integer(1)],
            vec![Value::Integer(2)],
            vec![Value::Integer(3)]
        ]
    );
}
