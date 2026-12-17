use anyhow::Result;
use hive_exec::Session;

#[test]
fn add_partition_rejects_hive_reserved_values_before_publishing() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let mut session = Session::new(
        tmp.path().join("warehouse"),
        tmp.path().join("catalog.json"),
        "test".into(),
    );
    session.execute(
        "CREATE TABLE t (id INT) PARTITIONED BY (ds STRING)",
        &mut |_, _| Ok(()),
    )?;
    for value in [
        "__HIVE_DEFAULT_PARTITION__",
        "__HIVE_DEFAULT_ZOOKEEPER_PARTITION__",
        "d_INTERMEDIATE_ORIGINAL",
        "d_INTERMEDIATE_ARCHIVED",
        "d_INTERMEDIATE_EXTRACTED",
    ] {
        let error = session
            .execute(
                &format!("ALTER TABLE t ADD PARTITION(ds='{value}')"),
                &mut |_, _| Ok(()),
            )
            .unwrap_err();
        assert!(format!("{error:#}").contains("10111"));
    }
    let mut rows = 0;
    session.execute(
        "ALTER TABLE t ADD PARTITION(ds='x__HIVE_DEFAULT_PARTITION__');
         ALTER TABLE t ADD PARTITION(ds='x_INTERMEDIATE_ORIGINAL_y');
         SHOW PARTITIONS t",
        &mut |_, row| {
            rows += usize::from(row.is_some());
            Ok(())
        },
    )?;
    assert_eq!(rows, 2);
    Ok(())
}
