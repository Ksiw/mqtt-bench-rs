use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::cli::{Config, Mode};
use crate::stats::{GlobalStats, StatsSnapshot};

#[derive(Default)]
struct RateBalancer {
    growing_windows: u8,
}

impl RateBalancer {
    fn update(&mut self, current: u64, sent: u64, received: u64, window: Duration) -> u64 {
        let deficit = sent.saturating_sub(received);
        if sent == 0 {
            self.growing_windows = 0;
            return current;
        }
        if deficit > sent / 200 {
            self.growing_windows += 1;
            if self.growing_windows < 3 {
                return current;
            }
            self.growing_windows = 0;
            let observed = (received as f64 / window.as_secs_f64() * 0.97) as u64;
            let ceiling = if current == 0 {
                u64::MAX
            } else {
                current - current / 50
            };
            return observed.min(ceiling).max(10_000);
        }
        self.growing_windows = 0;
        // Keep the rate steady while the receiver catches up.
        if current > 0 && received.abs_diff(sent) <= sent / 200 {
            return current.saturating_add((current / 50).max(10_000));
        }
        current
    }
}

pub(crate) async fn drain_publishers(stats: &GlobalStats, wait_for_delivery: bool) -> bool {
    stats.stop_publishing.store(true, Ordering::SeqCst);
    stats.publishing_stopped.notify_waiters();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if stats.active_publishers.load(Ordering::SeqCst) == 0 {
            if !wait_for_delivery {
                return true;
            }
            let snap = stats.snapshot();
            if snap.recv_msgs >= snap.pub_msgs {
                return true;
            }
        }
        if Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

pub(crate) async fn run_monitor(cfg: &Config, stats: &Arc<GlobalStats>) {
    let start = Instant::now();
    let mut prev_sec = StatsSnapshot::default();
    let mut prev_sample = start;
    let mut balancer = RateBalancer::default();
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    tick.tick().await;

    loop {
        tokio::select! {
            _ = tick.tick() => {
                let cur = stats.snapshot();
                let now = Instant::now();
                if cfg.balance && cfg.mode == Mode::Pair
                    && prev_sec.conn_ok + prev_sec.conn_err == cfg.clients as u64
                {
                    let current = stats.balanced_rate.load(Ordering::Relaxed);
                    let rate = balancer.update(
                        current,
                        cur.pub_msgs.saturating_sub(prev_sec.pub_msgs),
                        cur.recv_msgs.saturating_sub(prev_sec.recv_msgs),
                        now.duration_since(prev_sample),
                    );
                    let rate = if cfg.rate_per_sec > 0 { rate.min(cfg.rate_per_sec) } else { rate };
                    if rate != current {
                        stats.balanced_rate.store(rate, Ordering::Relaxed);
                    }
                }
                prev_sample = now;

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
                            cur.conn_ok, cfg.clients,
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

pub(crate) fn print_summary(
    cfg: &Config,
    snap: &StatsSnapshot,
    elapsed_s: f64,
    drained: Option<(&StatsSnapshot, f64)>,
) {
    let secs = elapsed_s.max(0.001);
    let pub_rate = (snap.pub_msgs as f64) / secs;
    let recv_rate = (snap.recv_msgs as f64) / secs;
    let p50 = snap.percentile_us(50.0);
    let p95 = snap.percentile_us(95.0);
    let p99 = snap.percentile_us(99.0);
    let p999 = snap.percentile_us(99.9);
    let max_us = (snap.lat_max_ns as f64) / 1000.0;

    let pending = snap.attempted.saturating_sub(snap.conn_ok + snap.conn_err);
    let unstarted = (cfg.clients as u64).saturating_sub(snap.attempted);
    let errors = crate::stats::ERROR_NAMES
        .iter()
        .zip(snap.errors)
        .map(|(name, count)| format!(r#""{name}":{count}"#))
        .collect::<Vec<_>>()
        .join(",");
    let drain_fields = drained.map(|(end, seconds)| {
        let missing = end.pub_msgs.saturating_sub(end.recv_msgs);
        format!(",\"drain_s\":{seconds:.3},\"final_pub_msgs\":{},\"final_recv_msgs\":{},\"unreceived_msgs\":{missing}", end.pub_msgs, end.recv_msgs)
    });

    if cfg.json {
        println!(
            "{{\"mode\":\"{}\",\"elapsed_s\":{:.3},\"conn_ok\":{},\"conn_err\":{},\"pending\":{pending},\"unstarted\":{unstarted},\"errors\":{{{errors}}},\"pub_msgs\":{},\"pub_acks\":{},\"recv_msgs\":{},\"pub_rate\":{:.1},\"recv_rate\":{:.1},\"p50_us\":{:.1},\"p95_us\":{:.1},\"p99_us\":{:.1},\"p999_us\":{:.1},\"max_us\":{:.1}{}}}",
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
            max_us,
            drain_fields.as_deref().unwrap_or("")
        );
    } else {
        println!("\n--- SUMMARY ({:.2}s) ---", secs);
        println!("conn_ok={} conn_err={}", snap.conn_ok, snap.conn_err);
        println!("pending={pending} unstarted={unstarted} errors={{{errors}}}");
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
        if let Some((end, seconds)) = drained {
            println!(
                "after drain ({seconds:.3}s): sent={} received={} unreceived={}",
                end.pub_msgs,
                end.recv_msgs,
                end.pub_msgs.saturating_sub(end.recv_msgs)
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn balance_backs_off_only_after_three_consecutive_deficits() {
        let mut balance = RateBalancer::default();
        let window = Duration::from_secs(1);
        assert_eq!(balance.update(0, 100_000, 80_000, window), 0);
        assert_eq!(balance.update(0, 100_000, 120_000, window), 0);
        for _ in 0..2 {
            assert_eq!(balance.update(0, 100_000, 80_000, window), 0);
        }
        assert_eq!(balance.update(0, 100_000, 80_000, window), 77_600);
        assert_eq!(balance.update(77_600, 77_600, 80_000, window), 77_600);
    }

    #[tokio::test]
    async fn pub_stop_finishes_partial_batch_without_waiting_for_subscribers() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let stats = GlobalStats::new(1);
        stats.active_publishers.store(1, Ordering::SeqCst);
        let (mut tx, mut rx) = tokio::io::duplex(8);
        let writer = async {
            tx.write_all(&[42; 32]).await.unwrap();
            stats.workers[0].pub_msgs.add(32);
            stats.active_publishers.store(0, Ordering::SeqCst);
        };
        let reader = async {
            stats.publishing_stopped.notified().await;
            let mut bytes = [0; 32];
            rx.read_exact(&mut bytes).await.unwrap();
            assert_eq!(bytes, [42; 32]);
        };
        let stop = async {
            assert!(drain_publishers(&stats, false).await);
            assert_eq!(stats.snapshot().pub_msgs, 32);
        };
        tokio::join!(biased; writer, reader, stop);
    }

    #[tokio::test]
    async fn drain_waits_for_an_active_writer_and_late_delivery() {
        let stats = GlobalStats::new(1);
        stats.active_publishers.store(1, Ordering::SeqCst);
        let finish = async {
            while !stats.stop_publishing.load(Ordering::SeqCst) {
                tokio::task::yield_now().await;
            }
            stats.workers[0].pub_msgs.add(1);
            stats.active_publishers.store(0, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(40)).await;
            stats.workers[0].recv_msgs.add(1);
        };
        let (received, ()) = tokio::join!(
            async {
                assert!(drain_publishers(&stats, true).await);
                stats.snapshot().recv_msgs
            },
            finish,
        );
        assert_eq!(received, 1);
    }
}
