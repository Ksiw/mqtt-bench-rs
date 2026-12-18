mod cli;
mod monitor;
mod mqtt_wire;
mod stats;
mod tls;
mod worker;

use std::net::ToSocketAddrs;
use std::sync::Arc;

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

    monitor_rt.block_on(run_monitor(&cfg, &stats));

    let measurement = if cfg.mode == Mode::Pair {
        let elapsed = stats.epoch.elapsed().as_secs_f64();
        let snapshot = stats.snapshot();
        monitor_rt.block_on(drain_publishers(&stats, true));
        let drain_secs = (stats.epoch.elapsed().as_secs_f64() - elapsed).max(0.0);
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
