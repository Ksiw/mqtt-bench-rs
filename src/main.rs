mod cli;
mod mqtt_wire;
mod stats;
mod worker;

use std::net::ToSocketAddrs;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use cli::{parse_args, Config, Mode};
use stats::{GlobalStats, StatsSnapshot};
use worker::spawn_worker;

fn main() {
    let cfg = match parse_args() {
        Ok(Some(c)) => c,
        Ok(None) => return,
        Err(e) => {
            eprintln!("Error: {e}");
            std::process::exit(1);
        }
    };

    let addr = match (cfg.host.as_str(), cfg.port).to_socket_addrs() {
        Ok(mut iter) => match iter.next() {
            Some(a) => a,
            None => {
                eprintln!("Error: could not resolve {}:{}", cfg.host, cfg.port);
                std::process::exit(1);
            }
        },
        Err(e) => {
            eprintln!("Error resolving {}:{}: {e}", cfg.host, cfg.port);
            std::process::exit(1);
        }
    };

    if !cfg.json {
        println!(
            "mqtt_bench_rs: mode={} target={} clients={} workers={} qos={} size={}B batch={} latency={}",
            cfg.mode, addr, cfg.clients, cfg.workers, cfg.qos, cfg.size, cfg.batch, cfg.latency
        );
    }

    let cfg = Arc::new(cfg);
    let stats = Arc::new(GlobalStats::new(cfg.workers));

    let base = cfg.clients / cfg.workers;
    let rem = cfg.clients % cfg.workers;
    let mut next_id = 0usize;
    let mut worker_handles = Vec::with_capacity(cfg.workers);

    for wid in 0..cfg.workers {
        let count = base + usize::from(wid < rem);
        let h = spawn_worker(wid, next_id, count, addr, Arc::clone(&cfg), Arc::clone(&stats));
        worker_handles.push(h);
        next_id += count;
    }

    let monitor_rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("failed to build monitor runtime");

    monitor_rt.block_on(run_monitor(&cfg, &stats));

    stats.trigger_stop();
    for h in worker_handles {
        let _ = h.join();
    }

    let final_snap = stats.snapshot();
    print_summary(&cfg, &final_snap, stats.epoch.elapsed().as_secs_f64());
}

async fn run_monitor(cfg: &Config, stats: &Arc<GlobalStats>) {
    let start = Instant::now();
    let mut prev_sec = StatsSnapshot::default();
    let mut prev_tick = StatsSnapshot::default();
    let mut tick = tokio::time::interval(Duration::from_millis(100));
    tick.tick().await;
    let mut sub_ticks: u64 = 0;

    loop {
        tokio::select! {
            _ = tick.tick() => {
                sub_ticks += 1;
                let cur = stats.snapshot();

                if cfg.balance && cfg.mode == Mode::Pair {
                    let d100_pub = cur.pub_msgs.saturating_sub(prev_tick.pub_msgs);
                    let d100_recv = cur.recv_msgs.saturating_sub(prev_tick.recv_msgs);
                    let cur_rate = stats.balanced_rate.load(Ordering::Relaxed);
                    let recv_sec = d100_recv.saturating_mul(10);

                    let new_rate = if cur_rate == 0 {
                        if d100_pub > 0 && d100_recv * 100 < d100_pub * 98 {
                            Some(((recv_sec as f64) * 0.95).max(10_000.0) as u64)
                        } else {
                            None
                        }
                    } else if d100_pub > 0 && d100_recv * 100 < d100_pub * 98 {
                        Some(((recv_sec as f64) * 0.95).min((cur_rate as f64) * 0.96).max(10_000.0) as u64)
                    } else {
                        Some((cur_rate * 102 / 100).max(cur_rate + 20_000))
                    };
                    if let Some(nr) = new_rate {
                        stats.balanced_rate.store(nr, Ordering::Relaxed);
                    }
                }
                prev_tick = cur.clone();

                if sub_ticks % 10 != 0 {
                    continue;
                }

                let elapsed = start.elapsed().as_secs();
                let d_pub = cur.pub_msgs.saturating_sub(prev_sec.pub_msgs);
                let d_ack = cur.pub_acks.saturating_sub(prev_sec.pub_acks);
                let d_recv = cur.recv_msgs.saturating_sub(prev_sec.recv_msgs);
                let d_pbytes = cur.pub_bytes.saturating_sub(prev_sec.pub_bytes);
                let d_rbytes = cur.recv_bytes.saturating_sub(prev_sec.recv_bytes);

                if !cfg.json {
                    match cfg.mode {
                        Mode::Conn => println!(
                            "[{elapsed:3}s] conn_ok={} conn_err={}",
                            cur.conn_ok, cur.conn_err
                        ),
                        Mode::Pub => println!(
                            "[{elapsed:3}s] conn={}/{} pub={}/s (ack={}/s) {:.2} MB/s",
                            cur.conn_ok, cur.clients_total(cfg.clients),
                            d_pub, d_ack,
                            (d_pbytes as f64) / 1_048_576.0
                        ),
                        Mode::Sub => {
                            if cfg.latency {
                                println!(
                                    "[{elapsed:3}s] conn={}/{} recv={}/s {:.2} MB/s p50={:.0}us p99={:.0}us max={:.0}us",
                                    cur.conn_ok, cfg.clients,
                                    d_recv,
                                    (d_rbytes as f64) / 1_048_576.0,
                                    cur.percentile_us(50.0),
                                    cur.percentile_us(99.0),
                                    (cur.lat_max_ns as f64) / 1000.0
                                );
                            } else {
                                println!(
                                    "[{elapsed:3}s] conn={}/{} recv={}/s {:.2} MB/s",
                                    cur.conn_ok, cfg.clients,
                                    d_recv,
                                    (d_rbytes as f64) / 1_048_576.0
                                );
                            }
                        }
                        Mode::Pair => {
                            if cfg.latency {
                                println!(
                                    "[{elapsed:3}s] conn={}/{} pub={}/s recv={}/s p50={:.0}us p99={:.0}us",
                                    cur.conn_ok, cfg.clients,
                                    d_pub, d_recv,
                                    cur.percentile_us(50.0),
                                    cur.percentile_us(99.0)
                                );
                            } else {
                                println!(
                                    "[{elapsed:3}s] conn={}/{} pub={}/s recv={}/s",
                                    cur.conn_ok, cfg.clients,
                                    d_pub, d_recv
                                );
                            }
                        }
                    }
                }
                prev_sec = cur;

                if cfg.duration_secs > 0 && elapsed >= cfg.duration_secs {
                    break;
                }
            }
            _ = tokio::signal::ctrl_c() => {
                break;
            }
        }
    }
}

trait SnapshotExt {
    fn clients_total(&self, n: usize) -> usize;
}

impl SnapshotExt for StatsSnapshot {
    fn clients_total(&self, n: usize) -> usize {
        n
    }
}

fn print_summary(cfg: &Config, snap: &StatsSnapshot, elapsed_s: f64) {
    let secs = elapsed_s.max(0.001);
    let pub_rate = (snap.pub_msgs as f64) / secs;
    let recv_rate = (snap.recv_msgs as f64) / secs;
    let p50 = snap.percentile_us(50.0);
    let p95 = snap.percentile_us(95.0);
    let p99 = snap.percentile_us(99.0);
    let p999 = snap.percentile_us(99.9);
    let max_us = (snap.lat_max_ns as f64) / 1000.0;

    if cfg.json {
        println!(
            "{{\"mode\":\"{}\",\"elapsed_s\":{:.3},\"conn_ok\":{},\"conn_err\":{},\"pub_msgs\":{},\"pub_acks\":{},\"recv_msgs\":{},\"pub_rate\":{:.1},\"recv_rate\":{:.1},\"p50_us\":{:.1},\"p95_us\":{:.1},\"p99_us\":{:.1},\"p999_us\":{:.1},\"max_us\":{:.1}}}",
            cfg.mode,
            secs,
            snap.conn_ok,
            snap.conn_err,
            snap.pub_msgs,
            snap.pub_acks,
            snap.recv_msgs,
            pub_rate,
            recv_rate,
            p50,
            p95,
            p99,
            p999,
            max_us
        );
    } else {
        println!("\n--- SUMMARY ({:.2}s) ---", secs);
        println!("conn_ok={} conn_err={}", snap.conn_ok, snap.conn_err);
        if snap.pub_msgs > 0 {
            println!(
                "pub_total={} pub_acks={} avg_pub_rate={:.0}/s ({:.2} MB/s)",
                snap.pub_msgs,
                snap.pub_acks,
                pub_rate,
                (snap.pub_bytes as f64) / 1_048_576.0 / secs
            );
        }
        if snap.recv_msgs > 0 {
            println!(
                "recv_total={} avg_recv_rate={:.0}/s ({:.2} MB/s)",
                snap.recv_msgs,
                recv_rate,
                (snap.recv_bytes as f64) / 1_048_576.0 / secs
            );
        }
        if cfg.latency && snap.recv_msgs > 0 {
            println!(
                "latency_us: p50={:.0} p95={:.0} p99={:.0} p99.9={:.0} max={:.0}",
                p50, p95, p99, p999, max_us
            );
        }
    }
}
