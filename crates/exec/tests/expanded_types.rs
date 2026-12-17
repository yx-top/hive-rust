use anyhow::Result;
use hive_exec::Session;
use hive_metastore::DataType;
use hive_sql::{Decimal, Value};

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
fn decimal(text: &str, scale: u8) -> Value {
    Value::Decimal(Decimal::parse(text, 38, scale).unwrap())
}

#[test]
fn exact_decimal_temporal_and_nested_values_roundtrip_all_formats() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut session = Session::new(
        root.path().join("warehouse"),
        root.path().join("catalog.json"),
        "test".into(),
    );
    for format in ["TEXTFILE", "ORC", "PARQUET"] {
        rows(
            &mut session,
            &format!(
                "CREATE TABLE t_{format} (id INT, amount DECIMAL(20,4), day DATE, stamp TIMESTAMP, numbers ARRAY<INT>, labels MAP<STRING,INT>, detail STRUCT<x:INT,tags:ARRAY<STRING>>) STORED AS {format}"
            ),
        )?;
        rows(
            &mut session,
            &format!(
                "INSERT INTO t_{format} SELECT 1, CAST('9007199254740993.1250' AS DECIMAL(20,4)), DATE '2024-02-29', TIMESTAMP '2024-02-29 23:59:59.123456789', ARRAY(1,2,NULL), MAP('b',2,'a',CAST(NULL AS INT)), NAMED_STRUCT('x',7,'tags',ARRAY('v','w'))"
            ),
        )?;
        rows(
            &mut session,
            &format!("INSERT INTO t_{format} VALUES (2,NULL,NULL,NULL,NULL,NULL,NULL)"),
        )?;
        let output = rows(
            &mut session,
            &format!(
                "SELECT amount, day, stamp, numbers, labels, detail FROM t_{format} WHERE id=1"
            ),
        )?;
        assert_eq!(
            output,
            vec![vec![
                decimal("9007199254740993.1250", 4),
                Value::date("2024-02-29").unwrap(),
                Value::timestamp("2024-02-29 23:59:59.123456789").unwrap(),
                Value::Array(vec![Value::Integer(1), Value::Integer(2), Value::Null]),
                Value::Map(vec![
                    (Value::String("a".into()), Value::Null),
                    (Value::String("b".into()), Value::Integer(2))
                ]),
                Value::Struct(vec![
                    ("x".into(), Value::Integer(7)),
                    (
                        "tags".into(),
                        Value::Array(vec![Value::String("v".into()), Value::String("w".into())])
                    )
                ])
            ]],
            "{format}"
        );
        assert_eq!(
            rows(
                &mut session,
                &format!(
                    "SELECT numbers[0],numbers[99],labels['b'],detail.x,SIZE(numbers),SIZE(labels) FROM t_{format} WHERE detail.x=7"
                )
            )?,
            vec![vec![
                Value::Integer(1),
                Value::Null,
                Value::Integer(2),
                Value::Integer(7),
                Value::Integer(3),
                Value::Integer(2)
            ]],
            "{format}"
        );
        assert_eq!(
            rows(
                &mut session,
                &format!(
                    "SELECT amount,day,stamp,numbers,labels,detail FROM t_{format} WHERE id=2"
                )
            )?,
            vec![vec![Value::Null; 6]],
            "{format}"
        );
    }
    Ok(())
}

#[test]
fn decimal_calculations_preserve_precision_rounding_and_sql_nulls() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut s = Session::new(
        root.path().join("warehouse"),
        root.path().join("catalog.json"),
        "test".into(),
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT CAST('9007199254740993.12' AS DECIMAL(20,2))+CAST('0.01' AS DECIMAL(3,2)), CAST('1.235' AS DECIMAL(5,2)), CAST('-1.235' AS DECIMAL(5,2)), CAST('999.995' AS DECIMAL(5,2)), CAST('1.20' AS DECIMAL(4,2))*CAST('2.00' AS DECIMAL(4,2)), CAST('1' AS DECIMAL(5,0))/CAST('8' AS DECIMAL(5,0)), CAST('1.2' AS DECIMAL(4,1))/0"
        )?,
        vec![vec![
            decimal("9007199254740993.13", 2),
            decimal("1.24", 2),
            decimal("-1.24", 2),
            Value::Null,
            decimal("2.4000", 4),
            decimal("0.125000", 6),
            Value::Null
        ]]
    );
    rows(
        &mut s,
        "CREATE TABLE amounts (d DECIMAL(20,2)); INSERT INTO amounts VALUES ('1.25'),('2.75'),(NULL)",
    )?;
    assert_eq!(
        rows(&mut s, "SELECT SUM(d),AVG(d),MIN(d),MAX(d) FROM amounts")?,
        vec![vec![
            decimal("4.00", 2),
            decimal("2.000000", 6),
            decimal("1.25", 2),
            decimal("2.75", 2)
        ]]
    );
    assert_eq!(
        rows(&mut s, "SELECT d FROM amounts WHERE d>1.255 ORDER BY d")?,
        vec![vec![decimal("2.75", 2)]]
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT d FROM amounts WHERE d+CAST('0.00' AS DECIMAL(2,2))=CAST('1.25' AS DECIMAL(4,2))"
        )?,
        vec![vec![decimal("1.25", 2)]]
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT ROUND(CAST('9007199254740993.125' AS DECIMAL(22,3)),2), ROUND(CAST('-125.5' AS DECIMAL(8,1)),-1), ROUND(CAST('9.99' AS DECIMAL(3,2)))"
        )?,
        vec![vec![
            decimal("9007199254740993.13", 2),
            decimal("-130", 0),
            decimal("10", 0)
        ]]
    );
    Ok(())
}

#[test]
fn native_columnar_nested_empty_null_and_signed_decimal_roundtrip() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut s = Session::new(
        root.path().join("warehouse"),
        root.path().join("catalog.json"),
        "test".into(),
    );
    for format in ["ORC", "PARQUET"] {
        rows(
            &mut s,
            &format!(
                "CREATE TABLE edge_{format} (id INT, d DECIMAL(38,0), t TIMESTAMP, a ARRAY<STRUCT<x:INT>>, m MAP<STRING,ARRAY<INT>>, n STRUCT<x:INT>) STORED AS {format}"
            ),
        )?;
        rows(
            &mut s,
            &format!(
                "INSERT INTO edge_{format} SELECT 1,CAST('-99999999999999999999999999999999999999' AS DECIMAL(38,0)),TIMESTAMP '1960-01-02 03:04:05.123456789',CAST('[null,{{\"x\":null}},{{\"x\":4}}]' AS ARRAY<STRUCT<x:INT>>),CAST('{{\"a\":[],\"b\":null,\"c\":[null,3]}}' AS MAP<STRING,ARRAY<INT>>),CAST(NULL AS STRUCT<x:INT>)"
            ),
        )?;
        rows(
            &mut s,
            &format!(
                "INSERT INTO edge_{format} SELECT 2,0,TIMESTAMP '1970-01-01 00:00:00',CAST('[]' AS ARRAY<STRUCT<x:INT>>),CAST('{{}}' AS MAP<STRING,ARRAY<INT>>),NAMED_STRUCT('x',CAST(NULL AS INT))"
            ),
        )?;
        let output = rows(
            &mut s,
            &format!("SELECT d,t,a,m,n FROM edge_{format} ORDER BY id"),
        )?;
        assert_eq!(
            output[0][0],
            decimal("-99999999999999999999999999999999999999", 0),
            "{format}"
        );
        assert_eq!(
            output[0][1],
            Value::timestamp("1960-01-02 03:04:05.123456789").unwrap(),
            "{format}"
        );
        assert_eq!(
            output[0][2],
            Value::Array(vec![
                Value::Null,
                Value::Struct(vec![("x".into(), Value::Null)]),
                Value::Struct(vec![("x".into(), Value::Integer(4))])
            ]),
            "{format}"
        );
        assert_eq!(output[0][4], Value::Null, "{format}");
        assert_eq!(output[1][2], Value::Array(vec![]), "{format}");
        assert_eq!(output[1][3], Value::Map(vec![]), "{format}");
        assert_eq!(
            output[1][4],
            Value::Struct(vec![("x".into(), Value::Null)]),
            "{format}"
        );
        assert_eq!(
            rows(
                &mut s,
                &format!("SELECT SIZE(m['a']),m['b'],m['c'][1] FROM edge_{format} WHERE id=1")
            )?,
            vec![vec![Value::Integer(0), Value::Null, Value::Integer(3)]],
            "{format}"
        );
    }
    Ok(())
}

#[test]
fn temporal_functions_and_invalid_extended_values_are_checked() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut s = Session::new(
        root.path().join("warehouse"),
        root.path().join("catalog.json"),
        "test".into(),
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT DATE_ADD(DATE '2024-02-28',1), DATEDIFF(DATE '2024-03-01',DATE '2024-02-28'), YEAR(TIMESTAMP '2024-02-29 12:00:00.1'), CAST('2023-02-29' AS DATE), CAST('not-time' AS TIMESTAMP), CAST('x' AS DECIMAL(5,2))"
        )?,
        vec![vec![
            Value::date("2024-02-29").unwrap(),
            Value::Integer(2),
            Value::Integer(2024),
            Value::Null,
            Value::Null,
            Value::Null
        ]]
    );
    assert!(rows(&mut s, "SELECT MAP('a',1,'a',2)").is_err());
    assert!(rows(&mut s, "SELECT MAP(NULL,1)").is_err());
    assert!(rows(&mut s, "CREATE TABLE invalid (d DECIMAL(39,2))").is_err());
    let mut types = Vec::new();
    s.execute_typed("SELECT CAST('1.25' AS DECIMAL(9,2)), DATE '2024-01-01', TIMESTAMP '2024-01-01 01:02:03', ARRAY(1,2)",&mut |_,schema,_|{types=schema.to_vec();Ok(())})?;
    assert_eq!(
        types,
        vec![
            DataType::Decimal {
                precision: 9,
                scale: 2
            },
            DataType::Date,
            DataType::Timestamp,
            DataType::Array(Box::new(DataType::Int))
        ]
    );
    Ok(())
}
