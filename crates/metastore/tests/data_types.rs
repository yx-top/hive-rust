use hive_metastore::DataType;

#[test]
fn nested_type_declarations_are_canonical_and_bounded() {
    let ty = DataType::parse(
        " struct < Amount:decimal(38,9), events:array<map<string,timestamp>>, day:date > ",
    )
    .unwrap();
    assert_eq!(
        ty.as_sql(),
        "STRUCT<amount:DECIMAL(38,9),events:ARRAY<MAP<STRING,TIMESTAMP>>,day:DATE>"
    );
    assert_eq!(DataType::parse(&ty.as_sql()).unwrap(), ty);
    for invalid in [
        "DECIMAL(0)",
        "DECIMAL(39,0)",
        "DECIMAL(4,5)",
        "MAP<ARRAY<INT>,INT>",
        "STRUCT<x:INT,X:STRING>",
        "STRUCT<>",
        "ARRAY<INT> garbage",
    ] {
        assert!(DataType::parse(invalid).is_err(), "{invalid}");
    }
    let nested = format!("{}INT{}", "ARRAY<".repeat(18), ">".repeat(18));
    assert!(DataType::parse(&nested).is_err());
    assert!(DataType::parse(&"x".repeat(8193)).is_err());
}
