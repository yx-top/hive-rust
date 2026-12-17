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
    let mut rows = Vec::new();
    session.execute(sql, &mut |_, row| {
        if let Some(row) = row {
            rows.push(row.to_vec());
        }
        Ok(())
    })?;
    Ok(rows)
}

#[test]
fn projected_conditions_preserve_three_valued_logic_and_precedence() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut session = session(root.path());
    assert_eq!(
        rows(
            &mut session,
            "SELECT TRUE, FALSE, NOT TRUE, NOT NULL, TRUE AND CAST(NULL AS BOOLEAN), FALSE AND CAST(NULL AS BOOLEAN), TRUE OR CAST(NULL AS BOOLEAN), FALSE OR CAST(NULL AS BOOLEAN), NOT 1=2 AND 3>2, (1+2)*3=9, CAST(TRUE AND FALSE AS STRING), COALESCE(NULL, NOT FALSE)"
        )?,
        vec![vec![
            Value::Boolean(true),
            Value::Boolean(false),
            Value::Boolean(false),
            Value::Null,
            Value::Null,
            Value::Boolean(false),
            Value::Boolean(true),
            Value::Null,
            Value::Boolean(true),
            Value::Boolean(true),
            Value::String("FALSE".into()),
            Value::Boolean(true)
        ]]
    );
    rows(
        &mut session,
        "CREATE TABLE wide (id BIGINT); CREATE TABLE narrow (id INT); INSERT INTO wide VALUES (1), (2), (9223372036854775807), (NULL); INSERT INTO narrow VALUES (1), (3), (NULL)",
    )?;
    assert_eq!(
        rows(
            &mut session,
            "SELECT w.id FROM wide w JOIN narrow n ON w.id=n.id"
        )?,
        vec![vec![Value::Integer(1)]]
    );
    assert_eq!(
        rows(
            &mut session,
            "SELECT w.id, n.id FROM wide w LEFT JOIN narrow n ON w.id=n.id ORDER BY w.id LIMIT 3"
        )?,
        vec![
            vec![Value::Null, Value::Null],
            vec![Value::Integer(1), Value::Integer(1)],
            vec![Value::Integer(2), Value::Null]
        ]
    );
    Ok(())
}

#[test]
fn integer_expression_types_match_hive_without_wrapping_overflow() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut session = session(root.path());
    let mut types = Vec::new();
    session.execute_typed("SELECT 2+3*4, 7%3, -(-3), ABS(-5), COALESCE(NULL,4), 1+CAST(NULL AS INT), CAST(1 AS BIGINT)+2, COALESCE(CAST(1 AS INT), CAST(2 AS BIGINT)), CAST(TRUE AS STRING)", &mut |_, schema, _| {
        types = schema.to_vec();
        Ok(())
    })?;
    assert_eq!(
        types,
        vec![
            DataType::Int,
            DataType::Int,
            DataType::Int,
            DataType::Int,
            DataType::Int,
            DataType::Int,
            DataType::BigInt,
            DataType::BigInt,
            DataType::String
        ]
    );
    assert_eq!(
        rows(
            &mut session,
            "SELECT CAST(TRUE AS STRING), CAST(FALSE AS STRING)"
        )?,
        vec![vec![
            Value::String("TRUE".into()),
            Value::String("FALSE".into())
        ]]
    );
    for sql in [
        "SELECT 2147483647+1",
        "SELECT 50000*50000",
        "SELECT ABS(CAST('-2147483648' AS INT))",
        "SELECT -CAST('-2147483648' AS INT)",
        "SELECT 9223372036854775807+1",
    ] {
        assert!(rows(&mut session, sql).is_err(), "{sql}");
    }
    assert_eq!(
        rows(&mut session, "SELECT CAST(2147483647 AS BIGINT)+1")?,
        vec![vec![Value::Integer(2147483648)]]
    );
    Ok(())
}

#[test]
fn arithmetic_precedence_nulls_zero_division_and_checked_overflow() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut session = session(root.path());
    assert_eq!(
        rows(
            &mut session,
            "SELECT 2+3*4, (2+3)*4, 7/2, 7 DIV 2, 7%2, -3*2, -(1+2), NULL+1, 1/0, 1%0"
        )?,
        vec![vec![
            Value::Integer(14),
            Value::Integer(20),
            Value::Float(3.5),
            Value::Integer(3),
            Value::Integer(1),
            Value::Integer(-6),
            Value::Integer(-3),
            Value::Null,
            Value::Null,
            Value::Null
        ]]
    );
    assert_eq!(
        rows(&mut session, "SELECT -9223372036854775808")?,
        vec![vec![Value::Integer(i64::MIN)]]
    );
    assert!(rows(&mut session, "SELECT 9223372036854775807+1").is_err());
    assert!(rows(&mut session, "SELECT -(-9223372036854775808)").is_err());
    assert!(rows(&mut session, "SELECT 1e308*1e308").is_err());
    assert_eq!(
        rows(&mut session, "SELECT .5+.25, -.5*2")?,
        vec![vec![
            Value::Decimal(hive_sql::Decimal::parse("0.75", 38, 2).unwrap()),
            Value::Decimal(hive_sql::Decimal::parse("-1.0", 38, 1).unwrap())
        ]]
    );
    assert_eq!(
        rows(&mut session, "SELECT -9223372036854775808%-1")?,
        vec![vec![Value::Integer(0)]]
    );
    Ok(())
}

#[test]
fn string_numeric_and_lazy_null_functions() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut session = session(root.path());
    assert_eq!(
        rows(
            &mut session,
            "SELECT UPPER('Hive'), LOWER('RUST'), LENGTH('你好🌍'), SUBSTR('你好世界', -2, 2), CONCAT_WS('-', 'a', NULL, 'b'), TRIM(' hi '), REPLACE('a-b-a', 'a', 'z'), INSTR('你好世界', '世界'), REVERSE('你好')"
        )?,
        vec![vec![
            Value::String("HIVE".into()),
            Value::String("rust".into()),
            Value::Integer(3),
            Value::String("世界".into()),
            Value::String("a-b".into()),
            Value::String("hi".into()),
            Value::String("z-b-z".into()),
            Value::Integer(3),
            Value::String("好你".into())
        ]]
    );
    assert_eq!(
        rows(
            &mut session,
            "SELECT ABS(-7), FLOOR(2.9), CEIL(-1.2), ROUND(2.555,2), SQRT(-1), POWER(2,3), COALESCE(NULL,3), NVL(NULL,'ready'), NULLIF(1,1), IF(true,7,ABS(-9223372036854775808)), COALESCE(9,ABS(-9223372036854775808))"
        )?,
        vec![vec![
            Value::Integer(7),
            Value::Integer(2),
            Value::Integer(-1),
            Value::Decimal(hive_sql::Decimal::parse("2.56", 38, 2).unwrap()),
            Value::Null,
            Value::Float(8.0),
            Value::Integer(3),
            Value::String("ready".into()),
            Value::Null,
            Value::Integer(7),
            Value::Integer(9)
        ]]
    );
    assert_eq!(
        rows(
            &mut session,
            "SELECT CONCAT('a',NULL), GREATEST(1,2.5), LEAST(3,2), IF(NULL,1,2)"
        )?,
        vec![vec![
            Value::Null,
            Value::Decimal(hive_sql::Decimal::parse("2.5", 38, 1).unwrap()),
            Value::Integer(2),
            Value::Integer(2)
        ]]
    );
    Ok(())
}

#[test]
fn casts_return_declared_types_and_invalid_inputs_become_null() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut session = session(root.path());
    let mut types = Vec::new();
    let mut result = Vec::new();
    session.execute_typed("SELECT CAST('42' AS INT), CAST('bad' AS INT), CAST('128' AS TINYINT), CAST('1.25' AS DOUBLE), CAST(false AS STRING), CAST('false' AS BOOLEAN)", &mut |_, schema, row| {
        if let Some(row) = row { result.push(row.to_vec()); } else { types = schema.to_vec(); }
        Ok(())
    })?;
    assert_eq!(
        types,
        vec![
            DataType::Int,
            DataType::Int,
            DataType::TinyInt,
            DataType::Double,
            DataType::String,
            DataType::Boolean
        ]
    );
    assert_eq!(
        result,
        vec![vec![
            Value::Integer(42),
            Value::Null,
            Value::Null,
            Value::Float(1.25),
            Value::String("FALSE".into()),
            Value::Boolean(false)
        ]]
    );
    Ok(())
}

fn facts(session: &mut Session) -> Result<()> {
    rows(
        session,
        "CREATE TABLE facts (g STRING, n INT, label STRING); INSERT INTO facts VALUES ('a',1,' One '),('a',1,' One '),('a',2,'TWO'),('b',NULL,NULL),('b',NULL,NULL),('c',3,'THREE')",
    )?;
    Ok(())
}

#[test]
fn aggregate_expressions_distinct_having_and_aliases() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut session = session(root.path());
    facts(&mut session)?;
    assert_eq!(
        rows(
            &mut session,
            "SELECT g, COUNT(DISTINCT n), SUM(n*2), SUM(n)+COUNT(*) AS total FROM facts GROUP BY g HAVING COUNT(DISTINCT n)>1 ORDER BY total DESC"
        )?,
        vec![vec![
            Value::String("a".into()),
            Value::Integer(2),
            Value::Integer(8),
            Value::Integer(7)
        ]]
    );
    assert_eq!(
        rows(
            &mut session,
            "SELECT g FROM facts GROUP BY g HAVING COUNT(*)>1 ORDER BY g"
        )?,
        vec![
            vec![Value::String("a".into())],
            vec![Value::String("b".into())]
        ]
    );
    assert_eq!(
        rows(
            &mut session,
            "SELECT g, SUM(n) AS total FROM facts GROUP BY g HAVING (total+1)>4 AND NOT (total IS NULL) ORDER BY g"
        )?,
        vec![vec![Value::String("a".into()), Value::Integer(4)]]
    );
    assert_eq!(
        rows(
            &mut session,
            "SELECT COUNT(DISTINCT LOWER(TRIM(label))), SUM(DISTINCT n), AVG(DISTINCT n) FROM facts"
        )?,
        vec![vec![
            Value::Integer(3),
            Value::Integer(6),
            Value::Float(2.0)
        ]]
    );
    assert_eq!(
        rows(
            &mut session,
            "SELECT COUNT(DISTINCT n), SUM(n) FROM facts WHERE n>100 HAVING COUNT(*)=0"
        )?,
        vec![vec![Value::Integer(0), Value::Null]]
    );
    assert!(rows(&mut session, "SELECT SUM(MAX(n)) FROM facts").is_err());
    assert_eq!(
        rows(
            &mut session,
            "SELECT SUM(NULL), AVG(NULL), COUNT(DISTINCT NULL) FROM facts"
        )?,
        vec![vec![Value::Null, Value::Null, Value::Integer(0)]]
    );
    assert_eq!(
        rows(&mut session, "SELECT IF(COUNT(*)>0,SUM(n),0) FROM facts")?,
        vec![vec![Value::Integer(7)]]
    );
    assert!(rows(&mut session, "SELECT n,SUM(n) FROM facts GROUP BY g").is_err());
    Ok(())
}

#[test]
fn computed_where_order_and_distinct_preserve_sql_null_semantics() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut session = session(root.path());
    facts(&mut session)?;
    assert_eq!(
        rows(
            &mut session,
            "SELECT IF(n>1,UPPER(label),'small') FROM facts WHERE n=2"
        )?,
        vec![vec![Value::String("TWO".into())]]
    );
    assert_eq!(
        rows(
            &mut session,
            "SELECT IF(1=1 AND NOT (NULL IS NOT NULL),1,0), SUBSTR('abc',-4), FLOOR(9007199254740993)"
        )?,
        vec![vec![
            Value::Integer(1),
            Value::String(String::new()),
            Value::Integer(9007199254740993)
        ]]
    );
    assert_eq!(
        rows(
            &mut session,
            "SELECT DISTINCT n*2 AS doubled FROM facts WHERE NOT (n IS NULL) AND n+1>=3 ORDER BY doubled DESC"
        )?,
        vec![vec![Value::Integer(6)], vec![Value::Integer(4)]]
    );
    assert_eq!(
        rows(
            &mut session,
            "SELECT n FROM facts WHERE LOWER(TRIM(label))='one' AND n=n ORDER BY -n"
        )?,
        vec![vec![Value::Integer(1)], vec![Value::Integer(1)]]
    );
    assert_eq!(
        rows(&mut session, "SELECT n FROM facts WHERE NOT (n=NULL)")?,
        Vec::<Vec<Value>>::new()
    );
    assert!(rows(&mut session, "SELECT DISTINCT n FROM facts ORDER BY n+1").is_err());
    assert_eq!(
        rows(
            &mut session,
            "SELECT n FROM facts WHERE (IF(n>1,1,0)+1)>1 ORDER BY n"
        )?,
        vec![vec![Value::Integer(2)], vec![Value::Integer(3)]]
    );
    rows(&mut session, "CREATE TABLE empty (n INT)")?;
    assert!(
        rows(
            &mut session,
            "SELECT unknown_function(n) FROM empty LIMIT 0"
        )
        .is_err()
    );
    assert!(rows(&mut session, "SELECT SUM(n) FROM empty WHERE SUM(n)>1").is_err());
    Ok(())
}

#[test]
fn insert_select_uses_scalar_plan_and_preserves_atomic_failure() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut session = session(root.path());
    rows(
        &mut session,
        "CREATE TABLE input (n BIGINT); INSERT INTO input VALUES (1),(9223372036854775807); CREATE TABLE output (n BIGINT)",
    )?;
    assert!(rows(&mut session, "INSERT INTO output SELECT n+1 FROM input").is_err());
    assert_eq!(
        rows(&mut session, "SELECT COUNT(*) FROM output")?,
        vec![vec![Value::Integer(0)]]
    );
    rows(
        &mut session,
        "INSERT INTO output SELECT n*2 FROM input WHERE n<100",
    )?;
    assert_eq!(
        rows(&mut session, "SELECT * FROM output")?,
        vec![vec![Value::Integer(2)]]
    );
    Ok(())
}
