use anyhow::Result;
use hive_exec::Session;
use hive_metastore::DataType;
use hive_sql::Value;

fn session(root: &std::path::Path) -> Session {
    Session::new(
        root.join("warehouse"),
        root.join("catalog.json"),
        "test".into(),
    )
}

fn rows(session: &mut Session, sql: &str) -> Result<Vec<Vec<Value>>> {
    let mut result = Vec::new();
    session.execute(sql, &mut |_, row| {
        if let Some(row) = row {
            result.push(row.to_vec());
        }
        Ok(())
    })?;
    Ok(result)
}

fn integers(values: &[i64]) -> Vec<Vec<Value>> {
    values
        .iter()
        .map(|value| vec![Value::Integer(*value)])
        .collect()
}

#[test]
fn unions_preserve_bag_and_set_semantics_and_global_tails() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut s = session(root.path());
    assert_eq!(
        rows(
            &mut s,
            "SELECT 2 AS id UNION ALL SELECT 1 UNION ALL SELECT 2 ORDER BY id LIMIT 2"
        )?,
        integers(&[1, 2])
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT 2 AS id UNION SELECT 1 UNION SELECT 2 ORDER BY id DESC"
        )?,
        integers(&[2, 1])
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT 1 AS id UNION ALL SELECT 1 UNION SELECT 2 UNION ALL SELECT 2 ORDER BY 1"
        )?,
        integers(&[1, 2, 2])
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT NULL AS id UNION SELECT 1 UNION SELECT NULL ORDER BY id NULLS LAST"
        )?,
        vec![vec![Value::Integer(1)], vec![Value::Null]]
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT x.id FROM (SELECT 3 AS id UNION ALL SELECT 1 UNION SELECT 3) x ORDER BY id LIMIT 1"
        )?,
        integers(&[1])
    );
    assert_eq!(
        rows(
            &mut s,
            "(SELECT 2 AS id UNION ALL SELECT 1 ORDER BY id LIMIT 1) UNION ALL SELECT 3 ORDER BY id"
        )?,
        integers(&[1, 3])
    );
    let mut schema = Vec::new();
    s.execute_typed(
        "SELECT CAST(1 AS INT) AS id UNION ALL SELECT CAST(9223372036854775807 AS BIGINT)",
        &mut |_, types, _| {
            schema = types.to_vec();
            Ok(())
        },
    )?;
    assert_eq!(schema, vec![DataType::BigInt]);
    assert!(rows(&mut s, "SELECT 1 UNION SELECT 1, 2").is_err());
    assert!(rows(&mut s, "SELECT 1 UNION SELECT 'one'").is_err());
    Ok(())
}

#[test]
fn ctes_chain_shadow_join_and_insert_without_persisting_metadata() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut s = session(root.path());
    rows(
        &mut s,
        "CREATE TABLE t (id INT); INSERT INTO t VALUES (9); CREATE TABLE result (id INT)",
    )?;
    assert_eq!(
        rows(
            &mut s,
            "WITH t AS (SELECT 2 AS id UNION ALL SELECT 1), next AS (SELECT id+1 AS id FROM t) SELECT a.id FROM next a JOIN t b ON a.id=b.id"
        )?,
        integers(&[2])
    );
    assert_eq!(
        rows(
            &mut s,
            "WITH x AS (SELECT 1 AS id) SELECT q.id FROM (WITH x AS (SELECT 2 AS id) SELECT id FROM x) q UNION ALL SELECT id FROM x"
        )?,
        integers(&[2, 1])
    );
    assert_eq!(rows(&mut s, "SELECT id FROM t")?, integers(&[9]));
    assert!(rows(&mut s, "SELECT id FROM next").is_err());
    rows(
        &mut s,
        "INSERT INTO result SELECT 1 AS id UNION ALL SELECT 2",
    )?;
    rows(
        &mut s,
        "WITH source AS (SELECT 3 AS id) INSERT INTO result SELECT id FROM source",
    )?;
    rows(
        &mut s,
        "INSERT INTO result WITH source AS (SELECT 4 AS id) SELECT id FROM source",
    )?;
    assert_eq!(
        rows(&mut s, "SELECT id FROM result ORDER BY id")?,
        integers(&[1, 2, 3, 4])
    );
    assert!(
        rows(
            &mut s,
            "WITH missing AS (SELECT id FROM missing) SELECT * FROM missing"
        )
        .is_err()
    );
    Ok(())
}

#[test]
fn ranking_windows_partition_peers_and_nulls_are_stable() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut s = session(root.path());
    rows(
        &mut s,
        "CREATE TABLE events (id INT, category STRING, score INT); INSERT INTO events VALUES (1,'a',5),(2,'a',5),(3,'a',3),(4,'a',NULL),(5,'b',NULL),(6,'b',8)",
    )?;
    assert_eq!(
        rows(
            &mut s,
            "WITH groups AS (SELECT category, COUNT(*) AS total FROM events GROUP BY category) SELECT RANK() OVER (ORDER BY total DESC) FROM groups ORDER BY total DESC"
        )?,
        integers(&[1, 2])
    );
    assert!(
        rows(
            &mut s,
            "SELECT ROW_NUMBER() OVER () FROM events WHERE id=999"
        )?
        .is_empty()
    );
    let result = rows(
        &mut s,
        "SELECT id, ROW_NUMBER() OVER (PARTITION BY category ORDER BY score DESC NULLS LAST) AS rn, RANK() OVER (PARTITION BY category ORDER BY score DESC NULLS LAST) AS r, DENSE_RANK() OVER (PARTITION BY category ORDER BY score DESC NULLS LAST) AS d FROM events ORDER BY id",
    )?;
    assert_eq!(
        result,
        vec![
            vec![
                Value::Integer(1),
                Value::Integer(1),
                Value::Integer(1),
                Value::Integer(1)
            ],
            vec![
                Value::Integer(2),
                Value::Integer(2),
                Value::Integer(1),
                Value::Integer(1)
            ],
            vec![
                Value::Integer(3),
                Value::Integer(3),
                Value::Integer(3),
                Value::Integer(2)
            ],
            vec![
                Value::Integer(4),
                Value::Integer(4),
                Value::Integer(4),
                Value::Integer(3)
            ],
            vec![
                Value::Integer(5),
                Value::Integer(2),
                Value::Integer(2),
                Value::Integer(2)
            ],
            vec![
                Value::Integer(6),
                Value::Integer(1),
                Value::Integer(1),
                Value::Integer(1)
            ],
        ]
    );
    assert_eq!(
        rows(
            &mut s,
            "WITH ranked AS (SELECT id, ROW_NUMBER() OVER (PARTITION BY category ORDER BY score DESC NULLS LAST) AS rn FROM events WHERE id > 1) SELECT id FROM ranked WHERE rn=1 ORDER BY id"
        )?,
        integers(&[2, 6])
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT ROW_NUMBER() OVER (), RANK() OVER (), DENSE_RANK() OVER ()"
        )?,
        vec![vec![
            Value::Integer(1),
            Value::Integer(1),
            Value::Integer(1)
        ]]
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT id FROM events ORDER BY score DESC NULLS FIRST, id LIMIT 3"
        )?,
        integers(&[4, 5, 6])
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT id FROM events ORDER BY score ASC NULLS LAST, id LIMIT 3"
        )?,
        integers(&[3, 1, 2])
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT id FROM events ORDER BY ROW_NUMBER() OVER (ORDER BY id DESC) LIMIT 2"
        )?,
        integers(&[6, 5])
    );
    assert!(
        rows(
            &mut s,
            "SELECT ROW_NUMBER() OVER (ORDER BY RANK() OVER ()) FROM events"
        )
        .is_err()
    );
    Ok(())
}
