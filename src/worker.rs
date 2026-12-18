use crate::stats::ConnError;
mod stream;

use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use rustls::pki_types::ServerName;
use tokio::net::TcpSocket;
use tokio::task::LocalSet;
use tokio_rustls::TlsConnector;

use crate::cli::Config;
use crate::stats::GlobalStats;
use crate::tls::build_tls_connector;
use stream::run_stream;

pub fn spawn_worker(
    worker_id: usize,
    client_start: usize,
    client_count: usize,
    addr: SocketAddr,
    cfg: Arc<Config>,
    stats: Arc<GlobalStats>,
) -> std::thread::JoinHandle<()> {
    let tls_connector = if cfg.tls {
        build_tls_connector(cfg.insecure)
    } else {
        None
    };

    std::thread::Builder::new()
        .name(format!("bench-w{worker_id}"))
        .spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("failed to build current_thread runtime");

            let local = LocalSet::new();
            local.block_on(&rt, async move {
                run_worker_local(
                    worker_id,
                    client_start,
                    client_count,
                    addr,
                    cfg,
                    stats,
                    tls_connector,
                )
                .await;
            });
        })
        .expect("failed to spawn worker thread")
}

async fn run_worker_local(
    worker_id: usize,
    client_start: usize,
    client_count: usize,
    addr: SocketAddr,
    cfg: Arc<Config>,
    stats: Arc<GlobalStats>,
    tls_connector: Option<TlsConnector>,
) {
    let per_worker_conn_rate = if cfg.conn_rate > 0 {
        (cfg.conn_rate as f64 / cfg.workers as f64).max(1.0)
    } else {
        0.0
    };
    let conn_interval = if per_worker_conn_rate > 0.0 {
        Some(Duration::from_secs_f64(1.0 / per_worker_conn_rate))
    } else {
        None
    };

    let mut handles = Vec::with_capacity(client_count);
    for offset in 0..client_count {
        if stats.stop.load(Ordering::Relaxed) {
            break;
        }
        let client_idx = client_start + offset;
        let cfg_c = Arc::clone(&cfg);
        let stats_c = Arc::clone(&stats);
        let tls_c = tls_connector.clone();
        let mut stop_rx = stats.stop_rx.clone();
        handles.push(tokio::task::spawn_local(async move {
            tokio::select! {
                _ = run_client(worker_id, client_idx, addr, cfg_c, stats_c, tls_c) => {}
                _ = stop_rx.changed() => {}
            }
        }));
        if let Some(iv) = conn_interval {
            let mut stop_rx = stats.stop_rx.clone();
            tokio::select! {
                _ = tokio::time::sleep(iv) => {}
                _ = stop_rx.changed() => break,
            }
        }
    }

    for h in handles {
        let _ = h.await;
    }
}

async fn run_client(
    worker_id: usize,
    client_idx: usize,
    addr: SocketAddr,
    cfg: Arc<Config>,
    stats: Arc<GlobalStats>,
    tls_connector: Option<TlsConnector>,
) {
    let wstats = &stats.workers[worker_id];

    wstats.attempted.add(1);
    let socket = match if addr.is_ipv4() {
        TcpSocket::new_v4()
    } else {
        TcpSocket::new_v6()
    } {
        Ok(s) => s,
        Err(_) => {
            wstats.fail(ConnError::Socket);
            return;
        }
    };

    if let Some(start) = cfg.source_port_start {
        let ip = if addr.is_ipv4() {
            std::net::IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED)
        } else {
            std::net::IpAddr::V6(std::net::Ipv6Addr::UNSPECIFIED)
        };
        loop {
            let offset = stats.source_offset.fetch_add(1, Ordering::Relaxed);
            let Ok(port) = u16::try_from(u64::from(start) + offset) else {
                wstats.fail(ConnError::Bind);
                return;
            };
            match socket.bind(SocketAddr::new(ip, port)) {
                Ok(()) => break,
                Err(e) if e.kind() == std::io::ErrorKind::AddrInUse => continue,
                Err(_) => {
                    wstats.fail(ConnError::Bind);
                    return;
                }
            }
        }
    }

    let buf_bytes = (cfg.buf_kb * 1024) as u32;
    let _ = socket.set_send_buffer_size(buf_bytes);
    let _ = socket.set_recv_buffer_size(buf_bytes);
    let _ = socket.set_nodelay(cfg.nodelay);

    let tcp_stream = match socket.connect(addr).await {
        Ok(s) => s,
        Err(e) => {
            wstats.fail(if e.kind() == std::io::ErrorKind::AddrNotAvailable {
                ConnError::TcpAddr
            } else {
                ConnError::Tcp
            });
            return;
        }
    };

    if let Some(connector) = tls_connector {
        let server_name = ServerName::try_from(cfg.host.clone())
            .unwrap_or_else(|_| ServerName::IpAddress(addr.ip().into()));
        match connector.connect(server_name, tcp_stream).await {
            Ok(tls_stream) => {
                run_stream(tls_stream, worker_id, client_idx, cfg, stats).await;
            }
            Err(_) => {
                wstats.fail(ConnError::Tls);
            }
        }
    } else {
        run_stream(tcp_stream, worker_id, client_idx, cfg, stats).await;
    }
}
