use anyhow::Result;
use hive_exec::Session;
use hive_metastore::DataType as T;
use hive_sql::{Decimal, Value};

fn query(s: &mut Session, sql: &str) -> Result<(Vec<T>, Vec<Vec<Value>>)> {
    let mut types = Vec::new();
    let mut rows = Vec::new();
    s.execute_typed(sql, &mut |_, schema, row| {
        if let Some(row) = row {
            rows.push(row.to_vec());
        } else {
            types = schema.to_vec();
        }
        Ok(())
    })?;
    Ok((types, rows))
}
fn d(p: u8, s: u8) -> T {
    T::Decimal {
        precision: p,
        scale: s,
    }
}
fn v(text: &str, scale: u8) -> Value {
    Value::Decimal(Decimal::parse(text, 38, scale).unwrap())
}

#[test]
fn hive_void_literals_and_null_expressions_keep_their_inferred_types() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut s = Session::new(
        root.path().join("warehouse"),
        root.path().join("catalog.json"),
        "test".into(),
    );
    assert_eq!(
        query(
            &mut s,
            "SELECT NULL,CAST(NULL AS INT),CAST(NULL AS STRING),COALESCE(NULL,4),COALESCE(NULL,NULL),IF(TRUE,NULL,NULL),NVL(COALESCE(NULL,NULL),NULL)"
        )?,
        (
            vec![
                T::Null,
                T::Int,
                T::String,
                T::Int,
                T::Null,
                T::Null,
                T::Null
            ],
            vec![vec![
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Integer(4),
                Value::Null,
                Value::Null,
                Value::Null
            ]]
        )
    );
    assert_eq!(
        query(
            &mut s,
            "SELECT x FROM (SELECT COALESCE(NULL,NULL) AS x) q UNION ALL SELECT 3"
        )?,
        (
            vec![T::Int],
            vec![vec![Value::Null], vec![Value::Integer(3)]]
        )
    );
    // A failed cast remains typed, unlike an untyped NULL literal.
    assert_eq!(
        query(
            &mut s,
            "SELECT COALESCE(CAST(NULL AS BIGINT),NULL),CAST('bad' AS DECIMAL(9,2))"
        )?
        .0,
        vec![T::BigInt, d(9, 2)]
    );
    Ok(())
}

#[test]
fn hive_decimal_literal_arithmetic_and_round_precision_follow_source_rules() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut s = Session::new(
        root.path().join("warehouse"),
        root.path().join("catalog.json"),
        "test".into(),
    );
    assert_eq!(
        query(&mut s, "SELECT 7/2,1.0/0.0,ABS(-5),ROUND(2.25,1)")?,
        (
            vec![T::Double, d(7, 6), T::Int, d(3, 1)],
            vec![vec![
                Value::Float(3.5),
                Value::Null,
                Value::Integer(5),
                v("2.3", 1)
            ]]
        )
    );
    assert_eq!(
        query(
            &mut s,
            "SELECT 1.2300,0.00100,0.0,1e0,9223372036854775808,9007199254740993.125+0.001,ROUND(1.2,4),ROUND(1.2,1),ROUND(9.99,0),ROUND(-125,-1)"
        )?,
        (
            vec![
                d(3, 2),
                d(3, 3),
                d(1, 0),
                T::Double,
                d(19, 0),
                d(20, 3),
                d(5, 4),
                d(2, 1),
                d(2, 0),
                T::Int
            ],
            vec![vec![
                v("1.23", 2),
                v("0.001", 3),
                v("0", 0),
                Value::Float(1.0),
                v("9223372036854775808", 0),
                v("9007199254740993.126", 3),
                v("1.2000", 4),
                v("1.2", 1),
                v("10", 0),
                Value::Integer(-130)
            ]]
        )
    );
    // At precision >38 Hive keeps at least six fractional digits.
    assert_eq!(
        query(&mut s, "SELECT ROUND(2.25,1+1),ROUND(2.25,NULL)")?,
        (
            vec![d(3, 2), d(2, 0)],
            vec![vec![v("2.25", 2), Value::Null]]
        )
    );
    assert_eq!(query(&mut s,"SELECT CAST(NULL AS DECIMAL(38,20))*CAST(NULL AS DECIMAL(38,20)),CAST(NULL AS DECIMAL(38,20))/CAST(NULL AS DECIMAL(38,20))")?.0,vec![d(38,6),d(38,6)]);
    query(
        &mut s,
        "CREATE TABLE floating (x DOUBLE); INSERT INTO floating VALUES (1.25),(2.5)",
    )?;
    assert_eq!(
        query(&mut s, "SELECT x FROM floating WHERE x>1.255")?.1,
        vec![vec![Value::Float(2.5)]]
    );
    Ok(())
}

#[test]
fn hive_ordering_functions_reject_maps_recursively_and_enforce_arity() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut s = Session::new(
        root.path().join("warehouse"),
        root.path().join("catalog.json"),
        "test".into(),
    );
    query(
        &mut s,
        "CREATE TABLE src (id INT); INSERT INTO src VALUES (1)",
    )?;
    for sql in [
        "SELECT GREATEST(1)",
        "SELECT LEAST(1)",
        "SELECT MAX(MAP('k',1))",
        "SELECT MIN(MAP('k',1))",
        "SELECT MAX(ARRAY(MAP('k',1)))",
        "SELECT MIN(NAMED_STRUCT('m',MAP('k',1)))",
        "SELECT MAX(ARRAY(NAMED_STRUCT('m',MAP('k',1))))",
    ] {
        let error = query(&mut s, &format!("{sql} FROM src")).unwrap_err();
        assert!(
            format!("{error:#}").contains(if sql.contains("GREATEST") || sql.contains("LEAST") {
                "argument count"
            } else {
                "do not support MAP"
            }),
            "{sql}: {error:#}"
        );
    }
    assert_eq!(
        query(
            &mut s,
            "SELECT MAX(ARRAY(1,2)),MIN(NAMED_STRUCT('x',3)),MIN(NULL) FROM src"
        )?,
        (
            vec![
                T::Array(Box::new(T::Int)),
                T::Struct(vec![("x".into(), T::Int)]),
                T::Null
            ],
            vec![vec![
                Value::Array(vec![Value::Integer(1), Value::Integer(2)]),
                Value::Struct(vec![("x".into(), Value::Integer(3))]),
                Value::Null
            ]]
        )
    );
    Ok(())
}
