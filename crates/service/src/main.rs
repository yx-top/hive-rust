//! Blocking Thrift handlers with bounded admission and a separate diagnostics listener.
mod auth;
mod grants;
mod hms;
mod hs2;
mod monitor;
mod socket;

use anyhow::{Result, bail, ensure};
use auth::{Principal, Security};
use clap::{Parser, ValueEnum};
use monitor::Monitor;
use std::{
    collections::HashMap,
    io::{Read, Write},
    net::{Shutdown, SocketAddr, TcpStream},
    path::PathBuf,
    sync::{Arc, atomic::Ordering::Relaxed},
    time::{Duration, Instant},
};
use tokio::{net::TcpListener, task::JoinSet};

#[derive(Clone, Copy, ValueEnum)]
enum Service {
    Hiveserver2,
    Metastore,
}

#[derive(Parser)]
#[command(
    version,
    about = "Native Hive binary Thrift service with optional mutual TLS"
)]
struct Args {
    #[arg(value_enum)]
    service: Service,
    /// Non-loopback listeners require mutual TLS and an access policy.
    #[arg(long)]
    listen: Option<SocketAddr>,
    #[arg(long, default_value = "warehouse")]
    warehouse: PathBuf,
    #[arg(long, default_value = "metastore.json")]
    metastore: PathBuf,
    /// Fixed WebHDFS identity. Does not use the client-supplied username.
    #[arg(long, default_value = "hive")]
    user: String,
    /// Server PEM certificate chain, leaf first.
    #[arg(long)]
    tls_cert: Option<PathBuf>,
    #[arg(long)]
    tls_key: Option<PathBuf>,
    #[arg(long)]
    client_ca: Option<PathBuf>,
    /// JSON map of client certificate fingerprints to principals and roles.
    #[arg(long)]
    access_policy: Option<PathBuf>,
    /// Optional diagnostics on a separate loopback HTTP port.
    #[arg(long)]
    admin_listen: Option<SocketAddr>,
    /// Append JSON RPC metadata without SQL or request values.
    #[arg(long)]
    audit_log: Option<PathBuf>,
    #[arg(long,default_value_t=16,value_parser=clap::value_parser!(u16).range(1..=512))]
    max_connections: u16,
    #[arg(long,default_value_t=30,value_parser=clap::value_parser!(u64).range(1..=3600))]
    io_timeout_secs: u64,
    /// Maximum query time in seconds. Clients may request a shorter deadline.
    #[arg(long,default_value_t=300,value_parser=clap::value_parser!(u64).range(1..=86400))]
    query_timeout_secs: u64,
    #[arg(long,default_value_t=30,value_parser=clap::value_parser!(u64).range(1..=3600))]
    shutdown_grace_secs: u64,
}

struct Server {
    args: Args,
    security: Option<Security>,
    monitor: Monitor,
}

impl Server {
    fn handle(&self, socket: TcpStream, peer: SocketAddr) -> Result<()> {
        let timeout = Duration::from_secs(self.args.io_timeout_secs);
        socket.set_nodelay(true)?;
        let socket = socket::Socket::new(socket, timeout);
        match &self.security {
            Some(security) => match security.accept(&socket) {
                Ok((stream, identity)) => self.requests(stream, &socket, peer, Some(identity)),
                Err(_) => {
                    self.monitor.auth_failed.fetch_add(1, Relaxed);
                    Ok(())
                }
            },
            None => self.requests(&socket, &socket, peer, None),
        }
    }

    fn requests(
        &self,
        stream: impl Read + Write,
        socket: &socket::Socket,
        peer: SocketAddr,
        identity: Option<&Principal>,
    ) -> Result<()> {
        let args = &self.args;
        let mut session = matches!(args.service, Service::Hiveserver2).then(|| {
            hs2::Server::new(
                args.warehouse.clone(),
                args.metastore.clone(),
                args.user.clone(),
            )
            .with_query_timeout(args.query_timeout_secs)
        });
        hive_thrift::serve_with_deadlines(
            stream,
            || socket.begin_io(),
            |method, fields| {
                if self.monitor.draining.load(Relaxed) {
                    bail!("server draining");
                }
                let start = Instant::now();
                let principal = identity.map_or("local", |user| user.name.as_str());
                if let Some(user) = identity {
                    let authorized = user.authorize(args.service, method, fields).and_then(|()| {
                        if let (Some(grants), Some(session)) = (&user.grants, &session) {
                            grants.authorize(session, method, fields)?;
                        }
                        Ok(())
                    });
                    if authorized.is_err() {
                        self.monitor
                            .record(peer, principal, method, start, false, true);
                        if session.is_some() {
                            return Ok(auth::denied(method));
                        }
                        bail!("permission denied");
                    }
                }
                let result = match &mut session {
                    Some(server) => server.dispatch(method, fields),
                    None => hms::dispatch(&args.warehouse, &args.metastore, method, fields),
                };
                self.monitor.record(
                    peer,
                    principal,
                    method,
                    start,
                    monitor::succeeded(args.service, &result),
                    false,
                );
                result
            },
        )
    }
}

async fn shutdown_signal() -> Result<()> {
    #[cfg(unix)]
    {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        tokio::select! {
            _=terminate.recv()=>(),
            result=tokio::signal::ctrl_c()=>result?,
        }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await?;
    Ok(())
}

async fn serve(mut args: Args) -> Result<()> {
    let port = match args.service {
        Service::Hiveserver2 => 10000,
        Service::Metastore => 9083,
    };
    let address = args
        .listen
        .unwrap_or_else(|| SocketAddr::from(([127, 0, 0, 1], port)));
    let security = Security::load(&args)?;
    ensure!(
        address.ip().is_loopback() || security.is_some(),
        "non-loopback listener requires mTLS and an access policy"
    );
    ensure!(
        args.admin_listen.is_none_or(|addr| addr.ip().is_loopback()),
        "admin listener must use loopback"
    );
    ensure!(!args.user.trim().is_empty(), "empty service user");
    ensure!(
        !args.warehouse.as_os_str().is_empty() && !args.warehouse.to_string_lossy().contains("://"),
        "managed warehouse requires a local path"
    );
    args.warehouse = std::path::absolute(args.warehouse)?;
    args.metastore = std::path::absolute(args.metastore)?;
    let startup_catalog = args.metastore.clone();
    let startup_warehouse = args.warehouse.clone();
    tokio::task::spawn_blocking(move || {
        hive_metastore::Catalog::open(&startup_catalog, &startup_warehouse).map(drop)
    })
    .await??;
    ensure!(
        args.warehouse.is_dir(),
        "managed warehouse directory is unavailable"
    );
    monitor::validate_audit_path(&args)?;
    let monitor = Monitor::new(args.audit_log.as_deref())?;
    let listener = TcpListener::bind(address).await?;
    let admin = match args.admin_listen {
        Some(addr) => Some(TcpListener::bind(addr).await?),
        None => None,
    };
    println!("listening {}", listener.local_addr()?);
    if let Some(admin) = &admin {
        println!("admin {}", admin.local_addr()?);
    }
    let server = Arc::new(Server {
        args,
        security,
        monitor,
    });
    let mut workers = JoinSet::new();
    let mut probes = JoinSet::new();
    let mut connections: HashMap<tokio::task::Id, TcpStream> = HashMap::new();
    let stop = shutdown_signal();
    tokio::pin!(stop);
    loop {
        tokio::select! {
            result=&mut stop=>{result?;break;}
            Some(done)=workers.join_next_with_id(),if !workers.is_empty()=>{
                let id=match done {
                    Ok((id,()))=>id,
                    Err(error)=>{server.monitor.panics.fetch_add(1,Relaxed);error.id()}
                };
                connections.remove(&id);
                server.monitor.active.fetch_sub(1,Relaxed);
            }
            Some(_)=probes.join_next(),if !probes.is_empty()=>{}
            incoming=async {admin.as_ref().expect("admin enabled").accept().await},if admin.is_some() && probes.len()<4=>{
                if let Ok(socket)=incoming.and_then(|(stream,_)|blocking(stream)) {
                    let owner=Arc::clone(&server);
                    probes.spawn_blocking(move || {
                        let _=owner.monitor.serve(socket,&owner.args.warehouse,&owner.args.metastore);
                    });
                } else {
                    server.monitor.transport_errors.fetch_add(1,Relaxed);
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
            incoming=listener.accept()=>{
                let (stream,peer)=match incoming {
                    Ok(pair)=>pair,
                    Err(_)=>{
                        server.monitor.transport_errors.fetch_add(1,Relaxed);
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        continue;
                    }
                };
                if connections.len()>=usize::from(server.args.max_connections) {
                    server.monitor.rejected.fetch_add(1,Relaxed);
                    continue;
                }
                let Ok((socket,control))=blocking(stream).and_then(|socket|socket.try_clone().map(|control|(socket,control))) else {
                    server.monitor.transport_errors.fetch_add(1,Relaxed);
                    continue;
                };
                server.monitor.active.fetch_add(1,Relaxed);
                server.monitor.accepted.fetch_add(1,Relaxed);
                let owner=Arc::clone(&server);
                let handle=workers.spawn_blocking(move || {
                    if owner.handle(socket,peer).is_err(){owner.monitor.transport_errors.fetch_add(1,Relaxed);}
                });
                connections.insert(handle.id(),control);
            }
        }
    }
    server.monitor.draining.store(true, Relaxed);
    drop(listener);
    drop(admin);
    // Interrupt idle reads, leaving responses for work already in progress writable.
    for connection in connections.values() {
        let _ = connection.shutdown(Shutdown::Read);
    }
    let grace = Duration::from_secs(server.args.shutdown_grace_secs);
    if tokio::time::timeout(grace, async {
        while workers.join_next().await.is_some() {}
    })
    .await
    .is_err()
    {
        for connection in connections.values() {
            let _ = connection.shutdown(Shutdown::Both);
        }
        bail!("graceful shutdown deadline reached");
    }
    Ok(())
}

fn blocking(stream: tokio::net::TcpStream) -> std::io::Result<TcpStream> {
    let socket = stream.into_std()?;
    socket.set_nonblocking(false)?;
    Ok(socket)
}

fn main() -> Result<()> {
    let args = Args::parse();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(usize::from(args.max_connections) + 4)
        .thread_stack_size(4 * 1024 * 1024)
        .build()?;
    let result = runtime.block_on(serve(args));
    runtime.shutdown_timeout(Duration::from_secs(2));
    result
}
