use anyhow::Result;
use hive_exec::Session;
use hive_sql::Value;
fn new(tmp: &tempfile::TempDir) -> Session {
    Session::new(
        tmp.path().join("warehouse"),
        tmp.path().join("meta.json"),
        "test".into(),
    )
}
fn sql(engine: &mut Session, statement: &str) -> Result<Vec<Vec<Value>>> {
    let mut rows = Vec::new();
    engine.execute(statement, &mut |_, r| {
        if let Some(r) = r {
            rows.push(r.to_vec());
        }
        Ok(())
    })?;
    Ok(rows)
}
fn setup() -> Result<(tempfile::TempDir, Session, Session)> {
    let tmp = tempfile::tempdir()?;
    let (mut a, b) = (new(&tmp), new(&tmp));
    sql(
        &mut a,
        "CREATE TABLE a (v INT) STORED AS ORC TBLPROPERTIES ('transactional'='true'); CREATE TABLE b (v INT) PARTITIONED BY (dt INT) STORED AS PARQUET; INSERT INTO a VALUES (1); INSERT INTO b PARTITION(dt=1) VALUES (2)",
    )?;
    Ok((tmp, a, b))
}
#[test]
fn multi_table_commit_is_visible_together_and_survives_reopen() -> Result<()> {
    let (tmp, mut a, mut b) = setup()?;
    let query = "SELECT v FROM a UNION ALL SELECT v FROM b ORDER BY v";
    let old = sql(&mut a, query)?;
    sql(
        &mut a,
        "START TRANSACTION ISOLATION LEVEL SNAPSHOT READ WRITE; INSERT INTO a VALUES (3); INSERT INTO b PARTITION(dt=2) SELECT v FROM a",
    )?;
    let new_rows = sql(&mut a, query)?;
    assert_eq!(new_rows.len(), 5);
    assert_eq!(sql(&mut b, query)?, old);
    sql(&mut b, "START TRANSACTION READ ONLY")?;
    sql(&mut a, "COMMIT WORK")?;
    assert_eq!(sql(&mut b, query)?, old);
    assert_eq!(sql(&mut new(&tmp), query)?, new_rows);
    sql(&mut b, "COMMIT")?;
    sql(
        &mut a,
        "ALTER TABLE a COMPACT 'major' AND WAIT; ALTER TABLE b COMPACT 'major'; ALTER TABLE b COMPACT 'minor'",
    )?;
    assert_eq!(sql(&mut b, query)?, new_rows);
    Ok(())
}
#[test]
fn conflicting_writes_do_not_overwrite_committed_rows() -> Result<()> {
    let (_tmp, mut a, mut b) = setup()?;
    sql(&mut a, "START TRANSACTION; INSERT INTO a VALUES (9)")?;
    sql(
        &mut b,
        "START TRANSACTION; INSERT INTO a VALUES (8); COMMIT",
    )?;
    assert!(format!("{:#}", sql(&mut a, "COMMIT").unwrap_err()).contains("serialization failure"));
    assert_eq!(
        sql(&mut b, "SELECT v FROM a ORDER BY v")?,
        vec![vec![Value::Integer(1)], vec![Value::Integer(8)]]
    );
    Ok(())
}
#[test]
fn abort_rollback_and_disconnection_cleanup() -> Result<()> {
    let (_tmp, mut a, mut b) = setup()?;
    let query = "SELECT v FROM a";
    let initial = sql(&mut b, query)?;
    sql(&mut a, "START TRANSACTION; TRUNCATE TABLE a")?;
    assert!(sql(&mut a, query)?.is_empty());
    sql(&mut a, "ROLLBACK")?;
    assert_eq!(sql(&mut a, query)?, initial);
    sql(&mut a, "START TRANSACTION READ ONLY")?;
    assert!(sql(&mut a, "INSERT INTO a VALUES (8)").is_err());
    assert!(sql(&mut a, "COMMIT").is_err());
    sql(
        &mut a,
        "START TRANSACTION; INSERT OVERWRITE TABLE a VALUES (42)",
    )?;
    drop(a);
    assert_eq!(sql(&mut b, query)?, initial);
    Ok(())
}

#[test]
fn pushed_predicates_preserve_left_join_semantics_and_sorted_rows() -> Result<()> {
    let (_tmp, mut a, _b) = setup()?;
    sql(
        &mut a,
        "INSERT INTO a VALUES (2),(3),(NULL); INSERT INTO b PARTITION(dt=2) VALUES (2),(NULL),(6)",
    )?;
    let output = sql(
        &mut a,
        "SELECT a.v FROM a LEFT JOIN b ON a.v=b.v WHERE b.v IS NULL ORDER BY a.v NULLS FIRST",
    )?;
    assert_eq!(
        output,
        vec![
            vec![Value::Null],
            vec![Value::Integer(1)],
            vec![Value::Integer(3)]
        ]
    );
    let rows = sql(
        &mut a,
        "SELECT v FROM a WHERE (v>=2 AND v<3) OR v IS NULL ORDER BY v NULLS FIRST",
    )?;
    assert_eq!(rows, vec![vec![Value::Null], vec![Value::Integer(2)]]);
    Ok(())
}
