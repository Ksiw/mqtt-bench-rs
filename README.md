<div align="center">

# mqtt_bench_rs

**Ultra-fast, share-nothing MQTT 3.1.1 / 5.0 load generator built on Rust & Tokio**

**[English](#english)** · **[Русский](#русский)**

</div>

---

## English

### Why another generator?

During high-throughput benchmarking on ARM64 SBCs (e.g., Orange Pi 5 Max), Erlang/BEAM-based generators like `emqtt_bench` bottlenecked around ~150k msg/s (QoS 0) and ~31k msg/s (QoS 1) due to per-actor scheduling, heap GC, and per-message socket writes. `mqtt_bench_rs` eliminates those bottlenecks and pushes **4M+ msg/s** even from an 8-core ARM64 board over 1 Gbps Ethernet.

### Key Optimizations

- **Share-nothing per-core architecture:** Each OS worker thread (`-w`, defaults to all CPU cores) runs an isolated single-threaded Tokio runtime + `LocalSet`. Zero cross-thread work-stealing or mutex contention.
- **Zero-alloc hot-path & bitwise framing:** Pre-built wire `PUBLISH` templates (`PublishTemplate`), in-place `packet_id` and 8-byte monotonic timestamp patching, bitwise Variable Byte Integer (`VBI`) encoding/decoding, and `O(1)` buffer clearing.
- **TCP write batching:** Packs up to `--batch` messages (and `PUBACK`/`PUBREC`/`PUBREL`/`PUBCOMP` replies) into a single `write_all`.
- **Cache-line isolated stats & O(1) latency histogram:** `#[repr(align(64))]` per-worker atomic counters and a 64-bucket log2 latency histogram using `u64::leading_zeros()` for lock-free `p50` / `p95` / `p99` / `p99.9` / `max`.
- **Adaptive rate balancer (`--balance`):** Optional AIMD pacing controller in `pair` mode that keeps `pub_rate` aligned with what the broker and receiver can sustain with minimal latency and zero queue overflow.

### Build

```bash
cargo test --locked
cargo build --release --locked
```

#### Cross-compile for ARM64 (`aarch64`)

```bash
cargo build --release --target aarch64-unknown-linux-gnu
```

### Usage

```bash
# QoS 0 max throughput (64 pub/sub pairs, 16B payload, batch 128, 3 min, latency)
./target/release/mqtt_bench_rs pair --host 192.168.0.22 -p 11883 -V 4 -c 64 -t 'a/%i' -q 0 -s 16 -b 128 --latency -d 180

# QoS 1 with inflight=64
./target/release/mqtt_bench_rs pair --host 192.168.0.22 -p 11883 -V 4 -c 64 -t 'a/%i' -q 1 -F 64 -s 16 -b 32 --latency -d 180

# QoS 2 with TLS (self-signed cert)
./target/release/mqtt_bench_rs pair --host 192.168.0.22 -p 18883 -S --insecure -V 4 -c 64 -t 'a/%i' -q 2 -F 64 -s 16 -b 32 --latency -d 180

# Auto-balanced QoS 0 (zero drop, sub-millisecond p50)
./target/release/mqtt_bench_rs pair --host 192.168.0.22 -p 11883 -V 4 -c 64 -t 'a/%i' -q 0 -s 16 -b 128 --latency --balance -d 30
```

### Reproducible Broker Benchmark Script

`scripts/bench_broker.py` is **broker-agnostic** — it works with any MQTT broker (`Mosquitto`, `FlashMQ`, `NanoMQ`, `EMQX`, `Mochi`, `Rumqttd`, `LocalBro`, etc.). It runs `QoS 0`, `QoS 1`, and `QoS 2` benchmarks (locally or via SSH on a remote generator), samples the broker's `/proc/<pid>` CPU%, RSS, and open file descriptors every second, and outputs a Markdown table and JSON summary:

```bash
# Start any broker automatically via --broker-cmd (example: Mosquitto or FlashMQ)
python3 scripts/bench_broker.py \
  --name "Mosquitto" \
  --broker-host 192.168.0.22 \
  --port 11883 \
  --broker-cmd "mosquitto -c /tmp/mosquitto.conf" \
  --ssh-target pi5max@192.168.0.20 \
  --bench-bin './mqtt_bench_rs' \
  --duration 180 \
  --out-json results.json

# Or attach to an already running broker by PID (example: EMQX or systemd service)
python3 scripts/bench_broker.py \
  --name "EMQX" \
  --pid $(pgrep -n beam.smp) \
  --broker-host 192.168.0.22 \
  --port 11883 \
  --ssh-target pi5max@192.168.0.20 \
  --bench-bin './mqtt_bench_rs'
```

---

## Русский

### Зачем ещё один генератор?

При нагрузочном тестировании с ARM64-одноплатника (например, Orange Pi 5 Max) генераторы на Erlang/BEAM (`emqtt_bench`) упирались в собственный потолок около ~150k msg/s на QoS 0 и ~31k msg/s на QoS 1 из-за планировщика акторов, сборщика мусора и поштучных записей в сокет. `mqtt_bench_rs` убирает эти накладные расходы и выдаёт **4M+ msg/s** даже с 8-ядерного ARM64 по гигабитной сети.

### Ключевые оптимизации

- **Share-nothing архитектура:** каждый рабочий поток ОС (`-w`, по умолчанию равен числу ядер CPU) поднимает свой независимый однопоточный Tokio runtime (`current_thread` + `LocalSet`). Никакого work-stealing и блокировок между потоками.
- **Zero-alloc горячий путь и битовый разбор:** заранее собранные шаблоны `PUBLISH` (`PublishTemplate`), обновление `packet_id` и 8-байтного монотонного timestamp на месте (без аллокаций), побитовое кодирование/декодирование Variable Byte Integer (`VBI`) и очистка буфера за `O(1)`.
- **TCP-батчинг:** упаковка до `--batch` сообщений (и ответных `PUBACK`/`PUBREC`/`PUBREL`/`PUBCOMP`) в один системный вызов `write_all`.
- **Изолированная статистика и O(1) гистограмма задержек:** счётчики с выравниванием по кэш-линии (`#[repr(align(64))]`) и 64-бакетная логарифмическая гистограмма на `u64::leading_zeros()` для lock-free расчёта `p50` / `p95` / `p99` / `p99.9` / `max`.
- **Адаптивный балансир (`--balance`):** встроенный AIMD-регулятор для режима `pair`, который автоматически подстраивает скорость отправки под возможности брокера и приёмника с минимальной задержкой и без переполнения очередей.

### Сборка

```bash
cargo test --locked
cargo build --release --locked
```

#### Кросс-компиляция под ARM64 (`aarch64`)

```bash
cargo build --release --target aarch64-unknown-linux-gnu
```

### Примеры запуска

```bash
# Максимальный QoS 0 (64 пары pub/sub, payload 16B, батч 128, 3 минуты, замер latency)
./target/release/mqtt_bench_rs pair --host 192.168.0.22 -p 11883 -V 4 -c 64 -t 'a/%i' -q 0 -s 16 -b 128 --latency -d 180

# QoS 1 с окном inflight=64
./target/release/mqtt_bench_rs pair --host 192.168.0.22 -p 11883 -V 4 -c 64 -t 'a/%i' -q 1 -F 64 -s 16 -b 32 --latency -d 180

# QoS 2 по TLS (самоподписанный сертификат)
./target/release/mqtt_bench_rs pair --host 192.168.0.22 -p 18883 -S --insecure -V 4 -c 64 -t 'a/%i' -q 2 -F 64 -s 16 -b 32 --latency -d 180

# Автобалансировка QoS 0 (0% потерь, субмиллисекундный p50)
./target/release/mqtt_bench_rs pair --host 192.168.0.22 -p 11883 -V 4 -c 64 -t 'a/%i' -q 0 -s 16 -b 128 --latency --balance -d 30
```

### Скрипт воспроизводимого тестирования

`scripts/bench_broker.py` работает с **любым MQTT-брокером** (`Mosquitto`, `FlashMQ`, `NanoMQ`, `EMQX`, `Mochi`, `Rumqttd`, `LocalBro` и др.). Он автоматически прогоняет `QoS 0`, `QoS 1` и `QoS 2` (локально или по SSH на отдельном генераторе), раз в секунду снимает `CPU%`, `VmRSS` и число открытых дескрипторов брокера из `/proc/<pid>` и выводит готовую Markdown-таблицу и JSON:

```bash
# Автозапуск любого брокера через --broker-cmd (пример: Mosquitto или FlashMQ)
python3 scripts/bench_broker.py \
  --name "Mosquitto" \
  --broker-host 192.168.0.22 \
  --port 11883 \
  --broker-cmd "mosquitto -c /tmp/mosquitto.conf" \
  --ssh-target pi5max@192.168.0.20 \
  --bench-bin './mqtt_bench_rs' \
  --duration 180 \
  --out-json results.json

# Или подключение к уже запущенному брокеру по PID (пример: EMQX или systemd-служба)
python3 scripts/bench_broker.py \
  --name "EMQX" \
  --pid $(pgrep -n beam.smp) \
  --broker-host 192.168.0.22 \
  --port 11883 \
  --ssh-target pi5max@192.168.0.20 \
  --bench-bin './mqtt_bench_rs'
```
