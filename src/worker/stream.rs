use crate::stats::ConnError;
use std::cell::Cell;
use std::rc::Rc;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::Notify;

use crate::cli::{Config, Mode};
use crate::mqtt_wire::{
    build_connect_packet, build_subscribe_packet, parse_frames, write_puback, write_pubcomp,
    write_pubrec, write_pubrel, FrameEvent, PublishTemplate, PINGREQ_BYTES,
};
use crate::stats::GlobalStats;

struct ActivePublisher<'a>(&'a GlobalStats);

impl Drop for ActivePublisher<'_> {
    fn drop(&mut self) {
        self.0.active_publishers.fetch_sub(1, Ordering::SeqCst);
    }
}

pub(super) async fn run_stream<S>(
    mut stream: S,
    worker_id: usize,
    client_idx: usize,
    cfg: Arc<Config>,
    stats: Arc<GlobalStats>,
) where
    S: AsyncRead + AsyncWrite + Unpin + 'static,
{
    let wstats = &stats.workers[worker_id];
    let Some((mut read_buf, mut tmp, topic)) =
        prepare_stream(&mut stream, client_idx, worker_id, &cfg, &stats).await
    else {
        return;
    };

    // This gate is opt-in: existing pair runs still start each client on SUBACK.
    if cfg.preconnect_timeout_secs.is_some() {
        let mut start_rx = stats.start_tx.subscribe();
        if !*start_rx.borrow() && start_rx.changed().await.is_err() {
            return;
        }
        if cfg.rate_per_sec > 0 {
            // Spread the first batch across one pacing interval rather than
            // releasing every client into a synchronized burst.
            let delay = initial_batch_delay(&cfg, client_idx);
            let stopped = stats.publishing_stopped.notified();
            if stats.stop_publishing.load(Ordering::SeqCst) {
                return;
            }
            tokio::select! {
                _ = tokio::time::sleep(delay) => {}
                _ = stopped => return,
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
        stats.active_publishers.fetch_add(1, Ordering::SeqCst);
        let publisher = ActivePublisher(&stats);
        let mut tpl = PublishTemplate::new(cfg.proto, &topic, cfg.qos, cfg.size);
        let mut batch_buf = Vec::with_capacity(tpl.bytes.len() * cfg.batch);
        let mut next_pid: u16 = 1;

        let mut pace_start = Instant::now();
        let mut pace_sent: u64 = 0;
        let mut prev_dyn_rate: u64 = cfg.rate_per_sec;

        while !stats.stop_publishing.load(Ordering::SeqCst) {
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
                    let stopped = stats.publishing_stopped.notified();
                    if stats.stop_publishing.load(Ordering::SeqCst) {
                        break;
                    }
                    tokio::select! {
                        _ = tokio::time::sleep(Duration::from_secs_f64(expected_secs - elapsed_secs)) => {}
                        _ = stopped => break,
                    }
                }
            }
        }
        drop(publisher);
        if cfg.mode == Mode::Pair && stats.stop_publishing.load(Ordering::SeqCst) {
            if let Some(rh) = reader_handle {
                let _ = rh.await;
            }
            return;
        }
    } else if let Some(rh) = reader_handle {
        let _ = rh.await;
        return;
    }

    if let Some(rh) = reader_handle {
        rh.abort();
    }
}

async fn prepare_stream<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    client_idx: usize,
    worker_id: usize,
    cfg: &Config,
    stats: &GlobalStats,
) -> Option<(Vec<u8>, Vec<u8>, String)> {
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
        wstats.fail(ConnError::ConnectWrite);
        return None;
    }

    let mut read_buf = Vec::with_capacity(cfg.buf_kb * 1024);
    let mut tmp = vec![0u8; cfg.buf_kb * 1024];

    let mut conn_ok = false;
    while !stats.stop.load(Ordering::Relaxed) {
        let n = match stream.read(&mut tmp).await {
            Ok(0) | Err(_) => {
                wstats.fail(ConnError::ConnackIo);
                return None;
            }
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
            wstats.fail(ConnError::ConnackParse);
            return None;
        }
        if pos == read_buf.len() {
            read_buf.clear();
        } else if pos > 0 {
            read_buf.drain(..pos);
        }
        if failed {
            wstats.fail(ConnError::ConnackReject);
            return None;
        }
        if acked {
            conn_ok = true;
            break;
        }
    }

    if !conn_ok {
        return None;
    }
    let topic = cfg.topic.replace("%i", &client_idx.to_string());

    if matches!(cfg.mode, Mode::Sub | Mode::Pair) {
        let sub_pkt = build_subscribe_packet(cfg.proto, 1, &topic, cfg.qos);
        if stream.write_all(&sub_pkt).await.is_err() {
            wstats.fail(ConnError::SubscribeWrite);
            return None;
        }
        let mut sub_acked = false;
        let mut sub_failed = false;
        while !sub_acked && !stats.stop.load(Ordering::Relaxed) {
            let n = match stream.read(&mut tmp).await {
                Ok(0) | Err(_) => {
                    wstats.fail(ConnError::SubackIo);
                    return None;
                }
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
                wstats.fail(ConnError::SubackParse);
                return None;
            }
            if sub_failed {
                wstats.fail(ConnError::SubackReject);
                return None;
            }
            if pos == read_buf.len() {
                read_buf.clear();
            } else if pos > 0 {
                read_buf.drain(..pos);
            }
        }
        if !sub_acked {
            return None;
        }
    }

    wstats.conn_ok.add(1);
    Some((read_buf, tmp, topic))
}

fn initial_batch_delay(cfg: &Config, client_idx: usize) -> Duration {
    if cfg.rate_per_sec == 0 {
        return Duration::ZERO;
    }
    let batch = if cfg.qos == 0 {
        cfg.batch
    } else {
        cfg.batch.min(cfg.inflight)
    };
    let fraction = (client_idx as u32).wrapping_mul(2654435761) as f64 / 4294967296.0;
    let interval = batch as f64 * cfg.clients as f64 / cfg.rate_per_sec as f64;
    let limit = if cfg.duration_secs == 0 {
        // Avoid overflowing a timer for extreme argument combinations.
        u32::MAX as f64
    } else {
        cfg.duration_secs.min(u32::MAX as u64) as f64
    };
    Duration::from_secs_f64((fraction * interval).min(limit))
}

#[cfg(test)]
mod preconnect_tests {
    use super::*;

    #[test]
    fn first_batches_stagger_within_one_interval() {
        let cfg = Config {
            mode: Mode::Pair,
            clients: 4096,
            qos: 0,
            batch: 32,
            rate_per_sec: 1_000_000,
            ..Config::default()
        };
        let interval = Duration::from_secs_f64(32.0 * 4096.0 / 1_000_000.0);
        assert_eq!(initial_batch_delay(&cfg, 0), Duration::ZERO);
        assert!(initial_batch_delay(&cfg, 1) > Duration::ZERO);
        assert_ne!(initial_batch_delay(&cfg, 1), initial_batch_delay(&cfg, 2));
        assert!((0..cfg.clients).all(|i| initial_batch_delay(&cfg, i) < interval));
    }

    #[test]
    fn unlimited_rate_has_no_initial_delay() {
        let cfg = Config::default();
        assert_eq!(initial_batch_delay(&cfg, 123), Duration::ZERO);
    }
}
