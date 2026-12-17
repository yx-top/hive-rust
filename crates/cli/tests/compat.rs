use serde_json::Value;
use std::{collections::BTreeMap, path::Path, process::Command};

fn run_cli(root: &Path, sql: &str) -> String {
    let output = Command::new(env!("CARGO_BIN_EXE_hive"))
        .arg("--warehouse")
        .arg(root.join("warehouse"))
        .arg("--metastore")
        .arg(root.join("metastore.json"))
        .arg("-e")
        .arg(sql)
        .output()
        .expect("start hive CLI");
    assert!(
        output.status.success(),
        "SQL failed: {sql}\nstatus: {}\nstdout: {}\nstderr: {}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).expect("CLI stdout must be UTF-8")
}

fn expected_cell(value: &Value) -> String {
    match value {
        Value::Null => "NULL".to_owned(),
        Value::Bool(value) => value.to_string(),
        Value::Number(value) => value.to_string(),
        Value::String(value) => value.clone(),
        _ => panic!("compat fixture cells must be JSON scalars"),
    }
}

fn row_counts(rows: &[Vec<String>]) -> BTreeMap<Vec<String>, usize> {
    let mut counts = BTreeMap::new();
    for row in rows {
        *counts.entry(row.clone()).or_default() += 1;
    }
    counts
}

fn compare_rows(actual: &[Vec<String>], expected: &[Vec<String>]) -> Result<(), String> {
    let actual_counts = row_counts(actual);
    let expected_counts = row_counts(expected);
    if actual_counts == expected_counts {
        Ok(())
    } else {
        Err(format!(
            "row multiset mismatch\nexpected: {expected_counts:?}\nactual: {actual_counts:?}"
        ))
    }
}

#[test]
fn upstream_source_derived_cases_through_cli() {
    let fixture: Value = serde_json::from_str(include_str!("../../../compat/4.2.1/cases.json"))
        .expect("valid compatibility fixtures");
    assert_eq!(fixture["format_version"], 1);
    assert_eq!(fixture["evidence_kind"], "source_derived");
    let cases = fixture["cases"].as_array().expect("cases array");
    assert!(
        !cases.is_empty(),
        "compatibility fixture must contain cases"
    );

    for case in cases {
        let id = case["id"].as_str().expect("case ID");
        assert_eq!(case["comparison"], "row_multiset", "case {id}");
        let root = tempfile::tempdir().expect("isolated warehouse and metastore");
        for statement in case["setup"].as_array().expect("setup statements") {
            // Separate processes also exercise catalog and warehouse persistence.
            run_cli(root.path(), statement.as_str().expect("SQL statement"));
        }
        let stdout = run_cli(root.path(), case["query"].as_str().expect("query"));
        let actual: Vec<Vec<String>> = stdout
            .lines()
            .map(|line| line.split('\t').map(str::to_owned).collect())
            .collect();
        let expected: Vec<Vec<String>> = case["rows"]
            .as_array()
            .expect("expected rows")
            .iter()
            .map(|row| {
                row.as_array()
                    .expect("row array")
                    .iter()
                    .map(expected_cell)
                    .collect()
            })
            .collect();
        compare_rows(&actual, &expected).unwrap_or_else(|error| panic!("case {id}: {error}"));
    }
}

#[test]
fn multiset_comparison_detects_changed_duplicate_counts() {
    let a = vec!["a".to_owned()];
    let b = vec!["b".to_owned()];
    let expected = vec![a.clone(), a.clone(), b.clone()];
    let reordered = vec![b.clone(), a.clone(), a.clone()];
    let corrupted = vec![a, b.clone(), b];

    assert!(compare_rows(&reordered, &expected).is_ok());
    assert_eq!(corrupted.len(), expected.len());
    assert!(compare_rows(&corrupted, &expected).is_err());
}
