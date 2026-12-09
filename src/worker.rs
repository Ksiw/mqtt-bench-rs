use std::cell::Cell;
use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{ClientConfig, DigitallySignedStruct, Error as RustlsError, SignatureScheme};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpSocket;
use tokio::sync::Notify;
use tokio::task::LocalSet;
use tokio_rustls::TlsConnector;

use crate::cli::{Config, Mode};
use crate::mqtt_wire::{
    build_connect_packet, build_subscribe_packet, parse_frames, write_puback, write_pubcomp,
    write_pubrec, write_pubrel, FrameEvent, PublishTemplate, PINGREQ_BYTES,
};
use crate::stats::GlobalStats;

#[derive(Debug)]
struct NoCertVerifier;

impl ServerCertVerifier for NoCertVerifier {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, RustlsError> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, RustlsError> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, RustlsError> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        vec![
            SignatureScheme::RSA_PKCS1_SHA256,
            SignatureScheme::ECDSA_NISTP256_SHA256,
            SignatureScheme::RSA_PSS_SHA256,
            SignatureScheme::ED25519,
            SignatureScheme::RSA_PKCS1_SHA384,
            SignatureScheme::ECDSA_NISTP384_SHA384,
            SignatureScheme::RSA_PSS_SHA384,
            SignatureScheme::RSA_PKCS1_SHA512,
            SignatureScheme::RSA_PSS_SHA512,
        ]
    }
}

fn build_tls_connector(insecure: bool) -> Option<TlsConnector> {
    let provider = rustls::crypto::ring::default_provider();
    let builder = ClientConfig::builder_with_provider(Arc::new(provider))
        .with_safe_default_protocol_versions()
        .ok()?;
    let config = if insecure {
        builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(NoCertVerifier))
            .with_no_client_auth()
    } else {
        let roots = rustls::RootCertStore::empty();
        builder.with_root_certificates(roots).with_no_client_auth()
    };
    Some(TlsConnector::from(Arc::new(config)))
}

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

    let socket = match if addr.is_ipv4() {
        TcpSocket::new_v4()
    } else {
        TcpSocket::new_v6()
    } {
        Ok(s) => s,
        Err(_) => {
            wstats.conn_err.add(1);
            return;
        }
    };

    let buf_bytes = (cfg.buf_kb * 1024) as u32;
    let _ = socket.set_send_buffer_size(buf_bytes);
    let _ = socket.set_recv_buffer_size(buf_bytes);
    let _ = socket.set_nodelay(cfg.nodelay);

    let tcp_stream = match socket.connect(addr).await {
        Ok(s) => s,
        Err(_) => {
            wstats.conn_err.add(1);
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
                wstats.conn_err.add(1);
            }
        }
    } else {
        run_stream(tcp_stream, worker_id, client_idx, cfg, stats).await;
    }
}

async fn run_stream<S>(
    mut stream: S,
    worker_id: usize,
    client_idx: usize,
    cfg: Arc<Config>,
    stats: Arc<GlobalStats>,
) where
    S: AsyncRead + AsyncWrite + Unpin + 'static,
{
    let wstats = &stats.workers[worker_id];
    let client_id = format!("mbr_{}_{client_idx}", cfg.mode);
    let connect_pkt = build_connect_packet(
        cfg.proto,
        &client_id,
        cfg.keepalive,
        cfg.username.as_deref(),
        cfg.password.as_deref(),
    );
    if stream.write_all(&connect_pkt).await.is_err() {
        wstats.conn_err.add(1);
        return;
    }

    let mut read_buf = Vec::with_capacity(cfg.buf_kb * 1024);
    let mut tmp = vec![0u8; cfg.buf_kb * 1024];

    let mut conn_ok = false;
    while !stats.stop.load(Ordering::Relaxed) {
        let n = match stream.read(&mut tmp).await {
            Ok(0) | Err(_) => break,
            Ok(n) => n,
        };
        read_buf.extend_from_slice(&tmp[..n]);
        let mut pos = 0;
        let mut acked = false;
        let mut failed = false;
        if parse_frames(&read_buf, &mut pos, cfg.proto, |ev| {
            if let FrameEvent::Connack { reason_code } = ev {
                if reason_code == 0 {
                    acked = true;
                } else {
                    failed = true;
                }
            }
        })
        .is_err()
        {
            break;
        }
        if pos == read_buf.len() {
            read_buf.clear();
        } else if pos > 0 {
            read_buf.drain(..pos);
        }
        if failed {
            break;
        }
        if acked {
            conn_ok = true;
            break;
        }
    }

    if !conn_ok {
        wstats.conn_err.add(1);
        return;
    }
    wstats.conn_ok.add(1);

    let topic = cfg.topic.replace("%i", &client_idx.to_string());

    if matches!(cfg.mode, Mode::Sub | Mode::Pair) {
        let sub_pkt = build_subscribe_packet(cfg.proto, 1, &topic, cfg.qos);
        if stream.write_all(&sub_pkt).await.is_err() {
            return;
        }
        let mut sub_acked = false;
        let mut sub_failed = false;
        while !sub_acked && !stats.stop.load(Ordering::Relaxed) {
            let n = match stream.read(&mut tmp).await {
                Ok(0) | Err(_) => return,
                Ok(n) => n,
            };
            read_buf.extend_from_slice(&tmp[..n]);
            let mut pos = 0;
            if parse_frames(&read_buf, &mut pos, cfg.proto, |ev| {
                if let FrameEvent::Suback { success } = ev {
                    sub_acked = success;
                    sub_failed = !success;
                }
            })
            .is_err()
            {
                return;
            }
            if sub_failed {
                wstats.conn_err.add(1);
                return;
            }
            if pos == read_buf.len() {
                read_buf.clear();
            } else if pos > 0 {
                read_buf.drain(..pos);
            }
        }
    }

    if cfg.mode == Mode::Conn {
        let ka_secs = (cfg.keepalive / 2).max(1) as u64;
        let mut iv = tokio::time::interval(Duration::from_secs(ka_secs));
        iv.tick().await;
        while !stats.stop.load(Ordering::Relaxed) {
            tokio::select! {
                _ = iv.tick() => {
                    if stream.write_all(&PINGREQ_BYTES).await.is_err() {
                        break;
                    }
                }
                res = stream.read(&mut tmp) => {
                    match res {
                        Ok(0) | Err(_) => break,
                        Ok(_) => {}
                    }
                }
            }
        }
        return;
    }

    let (mut rd, wr) = tokio::io::split(stream);
    let inflight = Rc::new(Cell::new(0usize));
    let ack_notify = Rc::new(Notify::new());

    let needs_reader =
        matches!(cfg.mode, Mode::Sub | Mode::Pair) || (cfg.mode == Mode::Pub && cfg.qos > 0);
    let needs_writer = matches!(cfg.mode, Mode::Pub | Mode::Pair);

    let shared_wr = Rc::new(tokio::sync::Mutex::new(wr));

    let reader_handle = if needs_reader {
        let cfg_r = Arc::clone(&cfg);
        let stats_r = Arc::clone(&stats);
        let inflight_r = Rc::clone(&inflight);
        let notify_r = Rc::clone(&ack_notify);
        let wr_r = Rc::clone(&shared_wr);
        let send_acks = matches!(cfg.mode, Mode::Sub | Mode::Pair);
        Some(tokio::task::spawn_local(async move {
            let wstats_r = &stats_r.workers[worker_id];
            let mut ack_buf = Vec::with_capacity(2048);
            loop {
                if stats_r.stop.load(Ordering::Relaxed) {
                    break;
                }
                let n = match rd.read(&mut tmp).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => n,
                };
                read_buf.extend_from_slice(&tmp[..n]);
                let mut pos = 0usize;
                let mut r_msgs = 0u64;
                let mut r_bytes = 0u64;
                let mut acks = 0u64;
                let now_ns = if cfg_r.latency { stats_r.now_ns() } else { 0 };

                if parse_frames(&read_buf, &mut pos, cfg_r.proto, |ev| match ev {
                    FrameEvent::Publish {
                        qos,
                        packet_id,
                        payload,
                    } => {
                        r_msgs += 1;
                        r_bytes += payload.len() as u64;
                        if cfg_r.latency && payload.len() >= 8 {
                            let sent_ns = u64::from_le_bytes([
                                payload[0], payload[1], payload[2], payload[3], payload[4],
                                payload[5], payload[6], payload[7],
                            ]);
                            if now_ns >= sent_ns {
                                wstats_r.record_latency_ns(now_ns - sent_ns);
                            }
                        }
                        if send_acks {
                            if qos == 1 {
                                write_puback(packet_id, &mut ack_buf);
                            } else if qos == 2 {
                                write_pubrec(packet_id, &mut ack_buf);
                            }
                        }
                    }
                    FrameEvent::Puback { .. } | FrameEvent::Pubcomp { .. } => {
                        acks += 1;
                    }
                    FrameEvent::Pubrec { packet_id } => {
                        write_pubrel(packet_id, &mut ack_buf);
                    }
                    FrameEvent::Pubrel { packet_id } => {
                        if send_acks {
                            write_pubcomp(packet_id, &mut ack_buf);
                        }
                    }
                    _ => {}
                })
                .is_err()
                {
                    break;
                }

                if pos == read_buf.len() {
                    read_buf.clear();
                } else if pos > 0 {
                    read_buf.drain(..pos);
                }
                if r_msgs > 0 {
                    wstats_r.recv_msgs.add(r_msgs);
                    wstats_r.recv_bytes.add(r_bytes);
                }
                if acks > 0 {
                    wstats_r.pub_acks.add(acks);
                    let cur = inflight_r.get();
                    inflight_r.set(cur.saturating_sub(acks as usize));
                    notify_r.notify_one();
                }
                if !ack_buf.is_empty() {
                    let mut guard = wr_r.lock().await;
                    if guard.write_all(&ack_buf).await.is_err() {
                        break;
                    }
                    ack_buf.clear();
                }
            }
        }))
    } else {
        None
    };

    if needs_writer {
        let mut tpl = PublishTemplate::new(cfg.proto, &topic, cfg.qos, cfg.size);
        let mut batch_buf = Vec::with_capacity(tpl.bytes.len() * cfg.batch);
        let mut next_pid: u16 = 1;

        let mut pace_start = Instant::now();
        let mut pace_sent: u64 = 0;
        let mut prev_dyn_rate: u64 = cfg.rate_per_sec;

        while !stats.stop.load(Ordering::Relaxed) {
            let count = if cfg.qos == 0 {
                cfg.batch
            } else {
                let avail = cfg.inflight.saturating_sub(inflight.get());
                if avail == 0 {
                    tokio::select! {
                        _ = ack_notify.notified() => continue,
                        _ = tokio::time::sleep(Duration::from_millis(50)) => continue,
                    }
                }
                avail.min(cfg.batch)
            };

            batch_buf.clear();
            let ts = if cfg.latency {
                Some(stats.now_ns())
            } else {
                None
            };
            for _ in 0..count {
                let pid = if cfg.qos > 0 {
                    let p = next_pid;
                    next_pid = next_pid.wrapping_add(1);
                    if next_pid == 0 {
                        next_pid = 1;
                    }
                    p
                } else {
                    0
                };
                tpl.emit_into(pid, ts, &mut batch_buf);
            }

            {
                let mut guard = shared_wr.lock().await;
                if guard.write_all(&batch_buf).await.is_err() {
                    break;
                }
            }
            if cfg.qos > 0 {
                inflight.set(inflight.get() + count);
            }
            wstats.pub_msgs.add(count as u64);
            wstats.pub_bytes.add(batch_buf.len() as u64);
            pace_sent += count as u64;

            let active_global_rate = if cfg.balance {
                let b = stats.balanced_rate.load(Ordering::Relaxed);
                if cfg.rate_per_sec > 0 && b > 0 {
                    b.min(cfg.rate_per_sec)
                } else if b > 0 {
                    b
                } else {
                    cfg.rate_per_sec
                }
            } else {
                cfg.rate_per_sec
            };

            if active_global_rate != prev_dyn_rate {
                prev_dyn_rate = active_global_rate;
                pace_start = Instant::now();
                pace_sent = 0;
            }

            if active_global_rate > 0 {
                let client_rate = (active_global_rate as f64) / (cfg.clients as f64);
                let expected_secs = (pace_sent as f64) / client_rate;
                let elapsed_secs = pace_start.elapsed().as_secs_f64();
                if expected_secs > elapsed_secs + 0.001 {
                    tokio::time::sleep(Duration::from_secs_f64(expected_secs - elapsed_secs)).await;
                }
            }
        }
    } else if let Some(rh) = reader_handle {
        let _ = rh.await;
        return;
    }

    if let Some(rh) = reader_handle {
        rh.abort();
    }
}
