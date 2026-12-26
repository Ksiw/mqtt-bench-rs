use std::fmt;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    Pub,
    Sub,
    Pair,
    Conn,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Proto {
    Mqtt311,
    Mqtt5,
}

#[derive(Clone, Debug)]
pub struct Config {
    pub mode: Mode,
    pub host: String,
    pub port: u16,
    pub source_port_start: Option<u16>,
    pub proto: Proto,
    pub clients: usize,
    pub workers: usize,
    pub topic: String,
    pub qos: u8,
    pub size: usize,
    pub batch: usize,
    pub inflight: usize,
    pub rate_per_sec: u64,
    pub conn_rate: u64,
    pub duration_secs: u64,
    pub keepalive: u16,
    pub username: Option<String>,
    pub password: Option<String>,
    pub latency: bool,
    pub nodelay: bool,
    pub buf_kb: usize,
    pub json: bool,
    pub tls: bool,
    pub insecure: bool,
    pub balance: bool,
    pub preconnect_timeout_secs: Option<u64>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            mode: Mode::Pub,
            host: "127.0.0.1".to_string(),
            port: 1883,
            source_port_start: None,
            proto: Proto::Mqtt5,
            clients: 64,
            workers: 0,
            topic: "bench/%i".to_string(),
            qos: 0,
            size: 32,
            batch: 64,
            inflight: 64,
            rate_per_sec: 0,
            conn_rate: 0,
            duration_secs: 15,
            keepalive: 60,
            username: None,
            password: None,
            latency: false,
            nodelay: true,
            buf_kb: 64,
            json: false,
            tls: false,
            insecure: false,
            balance: false,
            preconnect_timeout_secs: None,
        }
    }
}

impl fmt::Display for Mode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Mode::Pub => f.write_str("pub"),
            Mode::Sub => f.write_str("sub"),
            Mode::Pair => f.write_str("pair"),
            Mode::Conn => f.write_str("conn"),
        }
    }
}

pub fn parse_args() -> Result<Option<Config>, String> {
    let mut args = std::env::args().skip(1);
    let Some(first) = args.next() else {
        print_help();
        return Ok(None);
    };
    if first == "-h" || first == "--help" {
        print_help();
        return Ok(None);
    }

    let mode = match first.as_str() {
        "pub" => Mode::Pub,
        "sub" => Mode::Sub,
        "pair" => Mode::Pair,
        "conn" => Mode::Conn,
        other => {
            return Err(format!(
                "Unknown mode '{other}'. Expected: pub | sub | pair | conn"
            ))
        }
    };

    let mut cfg = Config {
        mode,
        ..Config::default()
    };

    while let Some(arg) = args.next() {
        match arg.as_str() {
            "-h" | "--help" => {
                print_help();
                return Ok(None);
            }
            "--host" => cfg.host = next_val(&mut args, "--host")?,
            "-p" | "--port" => cfg.port = parse_num(&mut args, "--port")?,
            "-V" | "--version" => {
                let v: u8 = parse_num(&mut args, "--version")?;
                cfg.proto = match v {
                    4 => Proto::Mqtt311,
                    5 => Proto::Mqtt5,
                    _ => {
                        return Err("Unsupported MQTT version (use 4 for 3.1.1 or 5 for 5.0)".into())
                    }
                };
            }
            "-c" | "--clients" => cfg.clients = parse_num(&mut args, "--clients")?,
            "-w" | "--workers" => cfg.workers = parse_num(&mut args, "--workers")?,
            "-t" | "--topic" => cfg.topic = next_val(&mut args, "--topic")?,
            "-q" | "--qos" => {
                cfg.qos = parse_num(&mut args, "--qos")?;
                if cfg.qos > 2 {
                    return Err("Supported QoS levels: 0, 1, or 2".into());
                }
            }
            "-s" | "--size" => cfg.size = parse_num(&mut args, "--size")?,
            "-b" | "--batch" => cfg.batch = parse_num::<usize>(&mut args, "--batch")?.max(1),
            "-F" | "--inflight" => {
                cfg.inflight = parse_num::<usize>(&mut args, "--inflight")?.max(1)
            }
            "-r" | "--rate" => cfg.rate_per_sec = parse_num(&mut args, "--rate")?,
            "-R" | "--conn-rate" => cfg.conn_rate = parse_num(&mut args, "--conn-rate")?,
            "-d" | "--duration" => cfg.duration_secs = parse_num(&mut args, "--duration")?,
            "-k" | "--keepalive" => cfg.keepalive = parse_num(&mut args, "--keepalive")?,
            "-u" | "--username" => cfg.username = Some(next_val(&mut args, "--username")?),
            "-P" | "--password" => cfg.password = Some(next_val(&mut args, "--password")?),
            "--buf-kb" => cfg.buf_kb = parse_num::<usize>(&mut args, "--buf-kb")?.max(4),
            "--source-port-start" => {
                cfg.source_port_start = Some(parse_num(&mut args, "--source-port-start")?);
            }
            "--latency" => cfg.latency = true,
            "--no-nodelay" => cfg.nodelay = false,
            "--json" => cfg.json = true,
            "-S" | "--tls" => cfg.tls = true,
            "--insecure" => cfg.insecure = true,
            "--balance" => cfg.balance = true,
            "--preconnect" => {
                cfg.preconnect_timeout_secs.get_or_insert(45);
            }
            "--preconnect-timeout" => {
                cfg.preconnect_timeout_secs = Some(parse_num(&mut args, "--preconnect-timeout")?);
            }
            other => return Err(format!("Unknown argument: {other}")),
        }
    }

    if let Some(timeout) = cfg.preconnect_timeout_secs {
        if cfg.mode != Mode::Pair {
            return Err("--preconnect is only supported in pair mode".into());
        }
        if timeout == 0 {
            return Err("--preconnect-timeout must be >= 1".into());
        }
        if cfg.keepalive != 0 && timeout > cfg.keepalive as u64 {
            return Err("--preconnect-timeout exceeds keepalive; increase -k or set -k 0".into());
        }
    }
    if cfg.clients == 0 {
        return Err("--clients must be >= 1".into());
    }
    if cfg.inflight > u16::MAX as usize {
        return Err("--inflight must be <= 65535".into());
    }
    if cfg.buf_kb > u32::MAX as usize / 1024 {
        return Err("--buf-kb is too large".into());
    }
    for (name, value) in [
        ("--topic", Some(cfg.topic.as_str())),
        ("--username", cfg.username.as_deref()),
        ("--password", cfg.password.as_deref()),
    ] {
        if let Some(value) = value {
            if value.len() > u16::MAX as usize || value.contains('\0') {
                return Err(format!(
                    "{name} must fit in an MQTT string and contain no NUL"
                ));
            }
        }
    }
    if cfg.topic.is_empty() {
        return Err("--topic must not be empty".into());
    }
    if cfg.size > 268_435_455usize.saturating_sub(cfg.topic.len() + 32) {
        return Err("--size exceeds the MQTT packet size limit".into());
    }
    if cfg
        .batch
        .checked_mul(cfg.size + cfg.topic.len() + 32)
        .is_none()
    {
        return Err("--batch is too large".into());
    }
    if cfg.latency && cfg.size < 8 {
        cfg.size = 8;
    }
    if let Some(start) = cfg.source_port_start {
        if start < 1024 || cfg.clients > 65536 - usize::from(start) {
            return Err("--source-port-start requires enough ports in 1024..=65535".into());
        }
    }
    if cfg.workers == 0 {
        cfg.workers = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(4);
    }
    cfg.workers = cfg.workers.min(cfg.clients);
    Ok(Some(cfg))
}

fn next_val(args: &mut impl Iterator<Item = String>, flag: &str) -> Result<String, String> {
    args.next()
        .ok_or_else(|| format!("Missing value for {flag}"))
}

fn parse_num<T: std::str::FromStr>(
    args: &mut impl Iterator<Item = String>,
    flag: &str,
) -> Result<T, String> {
    let raw = next_val(args, flag)?;
    raw.parse::<T>()
        .map_err(|_| format!("Invalid numeric value '{raw}' for {flag}"))
}

fn print_help() {
    println!(
        "\
mqtt_bench_rs — Ultra-fast share-nothing MQTT load generator (Tokio)

USAGE:
  mqtt_bench_rs <pub|sub|pair|conn> [OPTIONS]

OPTIONS:
  --host <HOST>          Broker host [default: 127.0.0.1]
  -p, --port <PORT>      Broker port [default: 1883]
  -V, --version <4|5>    MQTT version: 4 (3.1.1) or 5 (5.0) [default: 5]
  -c, --clients <N>      Number of clients (pairs in 'pair' mode) [default: 64]
  -w, --workers <N>      Worker OS threads (0 = all CPU cores) [default: 0]
  -t, --topic <PATTERN>  Topic pattern (%i replaced by client index) [default: bench/%i]
  -q, --qos <0|1|2>      QoS level [default: 0]
  -s, --size <BYTES>     Payload size in bytes [default: 32]
  -b, --batch <N>        Messages per TCP write batch [default: 64]
  -F, --inflight <N>     Max unacked QoS 1 messages per client [default: 64]
  -r, --rate <MSG/S>     Global target publish rate (0 = unlimited) [default: 0]
  -R, --conn-rate <C/S>  Max connection rate per sec (0 = unlimited) [default: 0]
  -d, --duration <SECS>  Test duration in seconds (0 = until Ctrl+C) [default: 15]
  -k, --keepalive <SECS> MQTT keepalive seconds [default: 60]
  -u, --username <USER>  Optional MQTT username
  -P, --password <PASS>  Optional MQTT password
  --buf-kb <KB>          Socket read/write buffer size in KB [default: 64]
  --source-port-start <N> Bind outgoing ports from N through 65535, skipping busy ports
  --latency              Embed 8-byte monotonic timestamp & report p50/p95/p99/max
  --no-nodelay           Disable TCP_NODELAY (allow Nagle coalescing)
  -S, --tls              Enable TLS transport
  --insecure             Skip TLS certificate verification
  --balance              Auto-balance publish rate so recv keeps up with pub (pair mode)
  --preconnect           Wait for every CONNACK/SUBACK before measuring (pair mode)
                          With -r, stagger the initial batches. Default timeout: 45 s.
  --preconnect-timeout <SECS> Enable preconnect with a custom timeout
  --json                 Print final summary as JSON"
    );
}
