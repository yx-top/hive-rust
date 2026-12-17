mod config;

use anyhow::{Context, Result, bail};
use clap::Parser;
use hive_exec::Session;
use std::{
    env, fs,
    io::{self, BufRead, IsTerminal, Read, Write},
    path::PathBuf,
};

#[derive(Parser)]
#[command(name = "hive", version, about = "Native Hive SQL execution")]
struct Args {
    #[arg(long)]
    warehouse: Option<PathBuf>,
    #[arg(long)]
    metastore: Option<PathBuf>,
    #[arg(long)]
    user: Option<String>,
    #[arg(long, default_value = "default")]
    database: String,
    #[arg(short = 'e', long = "execute", conflicts_with = "file")]
    execute: Option<String>,
    #[arg(short = 'f', long)]
    file: Option<PathBuf>,
    #[arg(long)]
    config: Option<PathBuf>,
    #[arg(long, value_name = "KEY=VALUE")]
    hiveconf: Vec<String>,
}

fn main() {
    if let Err(error) = run(Args::parse()) {
        eprintln!("Error: {error:#}");
        std::process::exit(1);
    }
}

fn run(args: Args) -> Result<()> {
    let mut settings = config::Configuration::default();
    if let Some(path) = args.config {
        settings.load(&path)?;
    }
    for entry in args.hiveconf {
        let (key, value) = entry
            .split_once('=')
            .context("--hiveconf requires KEY=VALUE")?;
        if key.trim().is_empty() {
            bail!("--hiveconf property name is empty");
        }
        settings.set(key.trim().to_owned(), value.to_owned());
    }
    let warehouse = args.warehouse.unwrap_or_else(|| {
        PathBuf::from(
            settings
                .get("hive.metastore.warehouse.dir")
                .unwrap_or("./warehouse"),
        )
    });
    let metastore = args.metastore.unwrap_or_else(|| {
        PathBuf::from(
            settings
                .get("hive.rust.metastore.path")
                .unwrap_or("./metastore.json"),
        )
    });
    let user = args
        .user
        .or_else(default_user)
        .unwrap_or_else(|| "hive".into());
    if user.trim().is_empty() {
        bail!("user name must not be empty");
    }
    let header = settings.boolean("hive.cli.print.header", false)?;
    let mut session = Session::new(warehouse, metastore, user);
    session.use_database(&args.database)?;
    let mut stdout = io::stdout().lock();
    if let Some(sql) = args.execute {
        execute(&mut session, &sql, header, &mut stdout)?;
    } else if let Some(path) = args.file {
        let sql = fs::read_to_string(&path)
            .with_context(|| format!("read SQL file {}", path.display()))?;
        execute(&mut session, &sql, header, &mut stdout)?;
    } else if io::stdin().is_terminal() {
        repl(&mut session, header, &mut stdout)?;
    } else {
        let mut sql = String::new();
        io::stdin()
            .read_to_string(&mut sql)
            .context("read SQL from stdin")?;
        execute(&mut session, &sql, header, &mut stdout)?;
    }
    stdout.flush()?;
    Ok(())
}

fn default_user() -> Option<String> {
    ["HADOOP_USER_NAME", "USER", "USERNAME"]
        .into_iter()
        .find_map(|key| env::var(key).ok().filter(|value| !value.trim().is_empty()))
}

fn execute(session: &mut Session, sql: &str, header: bool, output: &mut impl Write) -> Result<()> {
    session.execute(sql, &mut |columns, row| {
        if let Some(values) = row {
            for (index, value) in values.iter().enumerate() {
                if index > 0 {
                    write!(output, "\t")?;
                }
                write!(output, "{value}")?;
            }
            writeln!(output)?;
        } else if header {
            writeln!(output, "{}", columns.join("\t"))?;
        }
        Ok(())
    })
}

fn repl(session: &mut Session, header: bool, output: &mut impl Write) -> Result<()> {
    let stdin = io::stdin();
    let mut input = stdin.lock();
    let mut sql = String::new();
    loop {
        if sql.is_empty() {
            eprint!("hive ({})> ", session.database());
        } else {
            eprint!("             > ");
        }
        io::stderr().flush()?;
        let mut line = String::new();
        if input.read_line(&mut line)? == 0 {
            if !sql.trim().is_empty() {
                execute(session, &sql, header, output)?;
            }
            return Ok(());
        }
        if sql.is_empty()
            && matches!(
                line.trim()
                    .trim_end_matches(';')
                    .trim()
                    .to_ascii_lowercase()
                    .as_str(),
                "quit" | "exit"
            )
        {
            return Ok(());
        }
        sql.push_str(&line);
        if hive_sql::is_complete(&sql) {
            if let Err(error) = execute(session, &sql, header, output) {
                eprintln!("Error: {error:#}");
            }
            output.flush()?;
            sql.clear();
        }
    }
}
