#!/usr/bin/env python3
"""Reproducible MQTT broker benchmark runner for mqtt_bench_rs.

Runs QoS 0, QoS 1, and QoS 2 benchmarks against a running broker (or a broker
started via --broker-cmd), samples broker CPU% (multi-core), RSS, and FD count
from /proc/<pid>, and outputs a Markdown table + JSON summary.
"""

import argparse
import json
import subprocess
import threading
import time
from pathlib import Path


def read_proc_sample(pid: int) -> tuple[float, int, int]:
    """Return (rss_mb, fds, cpu_ticks)."""
    rss_kb = 0
    for line in Path(f"/proc/{pid}/status").read_text().splitlines():
        if line.startswith("VmRSS:"):
            rss_kb = int(line.split()[1])
            break
    fds = len(list(Path(f"/proc/{pid}/fd").iterdir()))
    fields = Path(f"/proc/{pid}/stat").read_text().split()
    ticks = int(fields[13]) + int(fields[14])
    return rss_kb / 1024.0, fds, ticks


def sample_broker_loop(pid: int, stop_ev: threading.Event, out: dict) -> None:
    clk_tck = 100
    max_rss = 0.0
    max_cpu = 0.0
    max_fds = 0
    try:
        _, _, prev_ticks = read_proc_sample(pid)
    except OSError:
        return
    prev_t = time.monotonic()

    while not stop_ev.wait(1.0):
        try:
            rss_mb, fds, ticks = read_proc_sample(pid)
        except OSError:
            break
        now_t = time.monotonic()
        dt = max(now_t - prev_t, 0.001)
        cpu_pct = ((ticks - prev_ticks) / clk_tck / dt) * 100.0
        prev_ticks, prev_t = ticks, now_t
        max_rss = max(max_rss, rss_mb)
        max_cpu = max(max_cpu, cpu_pct)
        max_fds = max(max_fds, fds)

    out["max_rss_mb"] = round(max_rss, 2)
    out["max_cpu_pct"] = round(max_cpu, 1)
    out["max_fds"] = max_fds


def run_bench_case(args: argparse.Namespace, qos: int, pid: int | None) -> dict:
    batch = args.qos0_batch if qos == 0 else args.qos12_batch
    inflight_flag = f"-F {args.inflight} " if qos > 0 else ""
    tls_flag = "-S --insecure " if args.tls else ""
    bench_cmd = (
        f"ulimit -n 200000 && {args.bench_bin} pair "
        f"--host {args.broker_host} -p {args.port} {tls_flag}"
        f"-V {args.proto} -c {args.clients} -t '{args.topic}' "
        f"-q {qos} {inflight_flag}-s {args.size} -b {batch} "
        f"--latency -d {args.duration} --json"
    )

    stop_ev = threading.Event()
    proc_stats: dict = {"max_rss_mb": 0.0, "max_cpu_pct": 0.0, "max_fds": 0}
    mon_thread = None
    if pid is not None:
        mon_thread = threading.Thread(target=sample_broker_loop, args=(pid, stop_ev, proc_stats), daemon=True)
        mon_thread.start()

    if args.ssh_target:
        full_cmd = ["ssh", args.ssh_target, bench_cmd]
        if args.ssh_pass:
            full_cmd = ["sshpass", "-p", args.ssh_pass] + full_cmd
    else:
        full_cmd = ["sh", "-c", bench_cmd]

    proc = subprocess.run(full_cmd, capture_output=True, text=True)
    stop_ev.set()
    if mon_thread is not None:
        mon_thread.join(timeout=2.0)

    if proc.returncode != 0:
        raise RuntimeError(f"Benchmark failed (qos={qos}): {proc.stderr.strip()}")

    bench_json = {}
    for line in proc.stdout.strip().splitlines():
        if line.startswith("{"):
            bench_json = json.loads(line)

    return {
        "qos": qos,
        "bench": bench_json,
        **proc_stats,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--name", default="Broker", help="Broker label for report")
    parser.add_argument("--broker-host", default="127.0.0.1", help="Broker IP/hostname reachable by generator")
    parser.add_argument("--port", type=int, default=1883)
    parser.add_argument("--tls", action="store_true")
    parser.add_argument("--proto", type=int, default=4, choices=[4, 5], help="MQTT version: 4 (3.1.1) or 5 (5.0)")
    parser.add_argument("--clients", type=int, default=64)
    parser.add_argument("--topic", default="a/%i")
    parser.add_argument("--size", type=int, default=16)
    parser.add_argument("--qos0-batch", type=int, default=128)
    parser.add_argument("--qos12-batch", type=int, default=32)
    parser.add_argument("--inflight", type=int, default=64)
    parser.add_argument("--duration", type=int, default=180)
    parser.add_argument("--qos-list", default="0,1,2", help="Comma-separated QoS levels, e.g. 0,1,2")
    parser.add_argument("--pid", type=int, default=None, help="Existing broker PID to monitor")
    parser.add_argument("--broker-cmd", default=None, help="Optional shell command to start a fresh broker per QoS")
    parser.add_argument("--bench-bin", default="./target/release/mqtt_bench_rs")
    parser.add_argument("--ssh-target", default=None, help="Optional user@host for remote generator")
    parser.add_argument("--ssh-pass", default=None, help="Optional sshpass password")
    parser.add_argument("--out-json", type=Path, default=None)
    args = parser.parse_args()

    qos_levels = [int(x.strip()) for x in args.qos_list.split(",") if x.strip()]
    results = []

    print(f"\n| Broker | Mode | pub/s | recv/s | p50 | p99 | Peak CPU | Peak RSS | Max FDs |")
    print("|---|---|---:|---:|---:|---:|---:|---:|---:|")

    for qos in qos_levels:
        broker_proc = None
        pid = args.pid
        if args.broker_cmd:
            broker_proc = subprocess.Popen(["sh", "-c", f"ulimit -n 200000 && exec {args.broker_cmd}"],
                                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            time.sleep(1.5)
            pid = broker_proc.pid

        try:
            res = run_bench_case(args, qos, pid)
        finally:
            if broker_proc is not None:
                broker_proc.terminate()
                try:
                    broker_proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    broker_proc.kill()
                time.sleep(1.0)

        results.append(res)
        b = res["bench"]
        print(
            f"| {args.name} | QoS {qos} | {b.get('pub_rate', 0):,.0f} | {b.get('recv_rate', 0):,.0f} | "
            f"{b.get('p50_us', 0) / 1000:.1f} ms | {b.get('p99_us', 0) / 1000:.1f} ms | "
            f"{res['max_cpu_pct']}% | {res['max_rss_mb']} MB | {res['max_fds']} |"
        )

    if args.out_json:
        args.out_json.write_text(json.dumps(results, indent=2))


if __name__ == "__main__":
    main()
