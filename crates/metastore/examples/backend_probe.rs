//! Deterministic subprocess probe used by tools/metastore-db-e2e.py.
use hive_metastore::{Catalog, Column, DataType, Error, PreparedFile, StorageFormat, Table};
use std::{
    io::Write,
    path::PathBuf,
    time::{Duration, Instant},
};
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().collect();
    let mode = args.get(1).ok_or("mode required")?;
    let path = PathBuf::from(args.get(2).ok_or("catalog path required")?);
    let warehouse = PathBuf::from(args.get(3).ok_or("warehouse required")?);
    let timeout = args
        .get(4)
        .map(|s| s.parse::<u64>())
        .transpose()?
        .unwrap_or(5000);
    let start = Instant::now();
    let check = || {
        if start.elapsed() > Duration::from_millis(timeout) {
            Err(Error::Invalid("probe cancelled while waiting".into()))
        } else {
            Ok(())
        }
    };
    let read = mode == "read" || mode == "hold-read" || mode == "check-data";
    let mut catalog = if read {
        Catalog::open_read_cancellable(&path, &warehouse, check)?
    } else {
        Catalog::open_cancellable(&path, &warehouse, check)?
    };
    match mode.as_str() {
        "read" => println!("{}", catalog.database_names().collect::<Vec<_>>().join(",")),
        "check-data" => println!(
            "{}",
            std::fs::read_to_string(
                catalog
                    .table("default", "probe_data")
                    .ok_or("missing probe table")?
                    .data_path()
            )?
        ),
        "create" => {
            catalog.create_database(args.get(5).ok_or("database name required")?, None, false)?;
            println!("saved");
        }
        "hold-read" | "hold-write" => {
            println!("READY");
            std::io::stdout().flush()?;
            let mut input = String::new();
            std::io::stdin().read_line(&mut input)?;
        }
        "conflict" => {
            println!("READY");
            std::io::stdout().flush()?;
            let mut input = String::new();
            std::io::stdin().read_line(&mut input)?;
            match catalog.create_database("conflicting", None, false) {
                Err(Error::Conflict) => println!("CONFLICT"),
                other => return Err(format!("expected CAS conflict, received {other:?}").into()),
            }
        }
        "detached" => {
            let mut snapshot = catalog.detached(path.with_extension("private.json"), warehouse);
            if !catalog.snapshot_eq(&snapshot) {
                return Err("detached differs".into());
            }
            snapshot.create_database("private_only", None, false)?;
            if catalog
                .authoritative_snapshot()?
                .database("private_only")
                .is_some()
            {
                return Err("detached leaked into authority".into());
            }
            println!("detached-isolated");
        }
        "journal-crash" | "journal" => {
            let location = catalog
                .database("default")
                .ok_or("missing default database")?
                .location
                .join("hive-probe");
            if catalog.table("default", "probe_data").is_none() {
                std::fs::create_dir(&location)?;
                std::fs::write(location.join("data.tsv"), b"old-data")?;
                catalog.register_table(
                    "default",
                    Table {
                        metadata: Default::default(),
                        name: "probe_data".into(),
                        columns: vec![Column {
                            name: "id".into(),
                            data_type: DataType::String,
                        }],
                        format: StorageFormat::TextFile,
                        location: location.clone(),
                        properties: Default::default(),
                        external: false,
                        partition_keys: vec![],
                        partitions: vec![],
                    },
                    false,
                )?;
            }
            if mode == "journal" {
                let staged = location.join(".hive-probe-input");
                std::fs::write(&staged, b"committed-data")?;
                catalog.publish_managed_files(
                    "default",
                    "probe_data",
                    vec![PreparedFile {
                        values: vec![],
                        staged,
                    }],
                    vec![],
                )?;
                println!("journal-committed");
            } else {
                use sha2::{Digest, Sha256};
                let table = catalog
                    .table("default", "probe_data")
                    .ok_or("missing table")?;
                let id = ".hive-journal-probe0001";
                let backup = location.join(id);
                std::fs::create_dir(&backup)?;
                std::fs::copy(table.data_path(), backup.join("0.old"))?;
                let intent = serde_json::json!({"version":1,"id":id,"database":"default","table":"probe_data","database_location":catalog.database("default").ok_or("missing db")?.location,"before":table,"after":table,"entries":[{"values":[],"old":format!("{:x}",Sha256::digest(b"old-data")),"new":format!("{:x}",Sha256::digest(b"interrupted-data"))}]});
                let mut journal = path.as_os_str().to_os_string();
                journal.push(".managed-journal.json");
                std::fs::write(PathBuf::from(journal), serde_json::to_vec(&intent)?)?;
                std::fs::write(table.data_path(), b"interrupted-data")?;
                std::process::exit(86);
            }
        }
        _ => return Err("unknown mode".into()),
    }
    Ok(())
}
