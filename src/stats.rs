use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Instant;
use tokio::sync::{watch, Notify};

#[repr(align(64))]
pub struct CachePaddedU64(pub AtomicU64);

impl CachePaddedU64 {
    pub const fn new(v: u64) -> Self {
        Self(AtomicU64::new(v))
    }

    #[inline(always)]
    pub fn add(&self, v: u64) {
        self.0.fetch_add(v, Ordering::Relaxed);
    }

    #[inline(always)]
    pub fn store_max(&self, v: u64) {
        let mut cur = self.0.load(Ordering::Relaxed);
        while v > cur {
            match self
                .0
                .compare_exchange_weak(cur, v, Ordering::Relaxed, Ordering::Relaxed)
            {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
    }

    #[inline(always)]
    pub fn load(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }
}

#[derive(Clone, Copy)]
pub enum ConnError {
    Socket,
    Bind,
    TcpAddr,
    Tcp,
    Tls,
    ConnectWrite,
    ConnackIo,
    ConnackParse,
    ConnackReject,
    SubscribeWrite,
    SubackIo,
    SubackParse,
    SubackReject,
}

pub const ERROR_NAMES: [&str; 13] = [
    "socket",
    "bind",
    "tcp_addr",
    "tcp",
    "tls",
    "connect_write",
    "connack_io",
    "connack_parse",
    "connack_reject",
    "subscribe_write",
    "suback_io",
    "suback_parse",
    "suback_reject",
];

/// Per-worker cache-line-isolated stats slot (zero cross-core contention).
pub struct WorkerStats {
    pub conn_ok: CachePaddedU64,
    pub attempted: CachePaddedU64,
    errors: [CachePaddedU64; ERROR_NAMES.len()],
    pub pub_msgs: CachePaddedU64,
    pub pub_acks: CachePaddedU64,
    pub pub_bytes: CachePaddedU64,
    pub recv_msgs: CachePaddedU64,
    pub recv_bytes: CachePaddedU64,
    pub lat_max_ns: CachePaddedU64,
    pub lat_buckets: [CachePaddedU64; 64],
}

impl WorkerStats {
    pub fn new() -> Self {
        Self {
            conn_ok: CachePaddedU64::new(0),
            attempted: CachePaddedU64::new(0),
            errors: std::array::from_fn(|_| CachePaddedU64::new(0)),
            pub_msgs: CachePaddedU64::new(0),
            pub_acks: CachePaddedU64::new(0),
            pub_bytes: CachePaddedU64::new(0),
            recv_msgs: CachePaddedU64::new(0),
            recv_bytes: CachePaddedU64::new(0),
            lat_max_ns: CachePaddedU64::new(0),
            lat_buckets: std::array::from_fn(|_| CachePaddedU64::new(0)),
        }
    }

    pub fn fail(&self, stage: ConnError) {
        self.errors[stage as usize].add(1);
    }

    /// Record latency in nanoseconds into O(1) log2 bucket via leading_zeros().
    #[inline(always)]
    pub fn record_latency_ns(&self, ns: u64) {
        let bucket = if ns == 0 {
            0usize
        } else {
            (63 - ns.leading_zeros() as usize).min(63)
        };
        self.lat_buckets[bucket].add(1);
        self.lat_max_ns.store_max(ns);
    }
}

pub struct GlobalStats {
    pub workers: Vec<WorkerStats>,
    pub source_offset: AtomicU64,
    pub stop: AtomicBool,
    pub stop_tx: watch::Sender<bool>,
    pub stop_rx: watch::Receiver<bool>,
    pub balanced_rate: AtomicU64,
    pub start_tx: watch::Sender<bool>,
    pub stop_publishing: AtomicBool,
    pub publishing_stopped: Notify,
    pub active_publishers: AtomicU64,
    pub epoch: Instant,
}

impl GlobalStats {
    pub fn new(num_workers: usize) -> Self {
        let workers = (0..num_workers).map(|_| WorkerStats::new()).collect();
        let (stop_tx, stop_rx) = watch::channel(false);
        let (start_tx, _) = watch::channel(false);
        Self {
            workers,
            source_offset: AtomicU64::new(0),
            stop: AtomicBool::new(false),
            stop_tx,
            stop_rx,
            balanced_rate: AtomicU64::new(0),
            start_tx,
            stop_publishing: AtomicBool::new(false),
            publishing_stopped: Notify::new(),
            active_publishers: AtomicU64::new(0),
            epoch: Instant::now(),
        }
    }

    pub fn trigger_stop(&self) {
        self.stop.store(true, Ordering::Relaxed);
        let _ = self.stop_tx.send(true);
    }

    #[inline(always)]
    pub fn now_ns(&self) -> u64 {
        self.epoch.elapsed().as_nanos() as u64
    }

    pub fn snapshot(&self) -> StatsSnapshot {
        let mut s = StatsSnapshot::default();
        for w in &self.workers {
            s.conn_ok += w.conn_ok.load();
            s.attempted += w.attempted.load();
            for (total, count) in s.errors.iter_mut().zip(&w.errors) {
                *total += count.load();
            }
            s.pub_msgs += w.pub_msgs.load();
            s.pub_acks += w.pub_acks.load();
            s.pub_bytes += w.pub_bytes.load();
            s.recv_msgs += w.recv_msgs.load();
            s.recv_bytes += w.recv_bytes.load();
            s.lat_max_ns = s.lat_max_ns.max(w.lat_max_ns.load());
            for (i, b) in w.lat_buckets.iter().enumerate() {
                s.lat_buckets[i] += b.load();
            }
        }
        s.conn_err = s.errors.iter().sum();
        s
    }
}

#[derive(Clone)]
pub struct StatsSnapshot {
    pub conn_ok: u64,
    pub conn_err: u64,
    pub attempted: u64,
    pub errors: [u64; ERROR_NAMES.len()],
    pub pub_msgs: u64,
    pub pub_acks: u64,
    pub pub_bytes: u64,
    pub recv_msgs: u64,
    pub recv_bytes: u64,
    pub lat_max_ns: u64,
    pub lat_buckets: [u64; 64],
}

impl Default for StatsSnapshot {
    fn default() -> Self {
        Self {
            conn_ok: 0,
            conn_err: 0,
            attempted: 0,
            errors: [0; ERROR_NAMES.len()],
            pub_msgs: 0,
            pub_acks: 0,
            pub_bytes: 0,
            recv_msgs: 0,
            recv_bytes: 0,
            lat_max_ns: 0,
            lat_buckets: [0; 64],
        }
    }
}

impl StatsSnapshot {
    pub fn percentile_us(&self, pct: f64) -> f64 {
        let total: u64 = self.lat_buckets.iter().sum();
        if total == 0 {
            return 0.0;
        }
        let target = ((total as f64) * pct / 100.0).ceil() as u64;
        let mut cum = 0u64;
        for (b, &cnt) in self.lat_buckets.iter().enumerate() {
            cum += cnt;
            if cum >= target {
                // Midpoint of [2^b, 2^(b+1)) in nanoseconds -> microseconds
                let upper_ns = 1u64.checked_shl((b + 1) as u32).unwrap_or(u64::MAX);
                let lower_ns = if b == 0 { 0 } else { 1u64 << b };
                let mid_ns = (lower_ns / 2) + (upper_ns / 2);
                return (mid_ns as f64) / 1000.0;
            }
        }
        (self.lat_max_ns as f64) / 1000.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn latency_histogram_percentiles() {
        let g = GlobalStats::new(2);
        for _ in 0..95 {
            g.workers[0].record_latency_ns(100_000); // 100 us
        }
        for _ in 0..5 {
            g.workers[1].record_latency_ns(2_000_000); // 2000 us
        }
        let snap = g.snapshot();
        let p50 = snap.percentile_us(50.0);
        let p99 = snap.percentile_us(99.0);
        assert!((60.0..=150.0).contains(&p50), "p50={p50}");
        assert!((1000.0..=3000.0).contains(&p99), "p99={p99}");
        assert_eq!(snap.lat_max_ns, 2_000_000);
    }
}
