mod cli;
mod monitor;
mod mqtt_wire;
mod stats;
mod tls;
mod worker;

use std::net::ToSocketAddrs;
use std::sync::Arc;
use std::time::{Duration, Instant};

use cli::{parse_args, Mode};
use monitor::{drain_publishers, print_summary, run_monitor};
use stats::GlobalStats;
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
        let h = spawn_worker(
            wid,
            next_id,
            count,
            addr,
            Arc::clone(&cfg),
            Arc::clone(&stats),
        );
        worker_handles.push(h);
        next_id += count;
    }

    let monitor_rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("failed to build monitor runtime");

    // Preserve the original elapsed-time semantics unless the barrier is enabled.
    let measured_start = if let Some(timeout) = cfg.preconnect_timeout_secs {
        let ready = monitor_rt.block_on(async {
            tokio::select! {
                result = wait_for_connections(&stats, cfg.clients, Duration::from_secs(timeout)) => result,
                _ = tokio::signal::ctrl_c() => Err("interrupted"),
            }
        });
        if let Err(reason) = ready {
            let snap = stats.snapshot();
            eprintln!(
                "Preconnect failed ({reason}): ready={} errors={} expected={}",
                snap.conn_ok, snap.conn_err, cfg.clients
            );
            stats.trigger_stop();
            for h in worker_handles {
                let _ = h.join();
            }
            std::process::exit(2);
        }
        eprintln!("All {} connections and subscriptions ready", cfg.clients);
        let start = Instant::now();
        stats.start_tx.send_replace(true);
        start
    } else {
        stats.epoch
    };
    monitor_rt.block_on(run_monitor(&cfg, &stats));

    let measurement = if cfg.mode == Mode::Pair {
        let elapsed = measured_start.elapsed().as_secs_f64();
        let snapshot = stats.snapshot();
        monitor_rt.block_on(drain_publishers(&stats, true));
        let drain_secs = (measured_start.elapsed().as_secs_f64() - elapsed).max(0.0);
        Some((snapshot, elapsed, drain_secs))
    } else {
        if cfg.mode == Mode::Pub
            && cfg.qos == 0
            && !monitor_rt.block_on(drain_publishers(&stats, false))
        {
            eprintln!("QoS 0 write timeout: final batch counts may be incomplete");
        }
        None
    };

    stats.trigger_stop();
    for h in worker_handles {
        let _ = h.join();
    }

    let final_snap = stats.snapshot();
    if let Some((snapshot, elapsed, drain_secs)) = measurement {
        print_summary(&cfg, &snapshot, elapsed, Some((&final_snap, drain_secs)));
    } else {
        print_summary(&cfg, &final_snap, stats.epoch.elapsed().as_secs_f64(), None);
    }
}

/// Wait for MQTT readiness, not merely a successful TCP connection.
async fn wait_for_connections(
    stats: &GlobalStats,
    clients: usize,
    timeout: Duration,
) -> Result<(), &'static str> {
    loop {
        let snap = stats.snapshot();
        if snap.conn_err != 0 {
            return Err("connection or subscription rejected");
        }
        if stats.epoch.elapsed() >= timeout {
            return Err("timeout");
        }
        if snap.conn_ok == clients as u64 {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[cfg(test)]
mod preconnect_tests {
    use super::*;
    use crate::stats::ConnError;

    #[tokio::test]
    async fn preconnect_fails_on_missing_subscription() {
        let stats = GlobalStats::new(1);
        stats.workers[0].conn_ok.add(1);
        assert_eq!(
            wait_for_connections(&stats, 2, Duration::from_millis(12)).await,
            Err("timeout")
        );
        assert!(!*stats.start_tx.borrow());
    }

    #[tokio::test]
    async fn preconnect_rejects_errors() {
        let stats = GlobalStats::new(1);
        stats.workers[0].fail(ConnError::SubackReject);
        assert_eq!(
            wait_for_connections(&stats, 1, Duration::from_secs(1)).await,
            Err("connection or subscription rejected")
        );
    }

    #[tokio::test]
    async fn preconnect_accepts_all_ready() {
        let stats = GlobalStats::new(1);
        stats.workers[0].conn_ok.add(2);
        assert_eq!(
            wait_for_connections(&stats, 2, Duration::from_secs(1)).await,
            Ok(())
        );
    }
}
