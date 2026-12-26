<div align="center">

# mqtt_bench_rs

**Ultra-fast, share-nothing MQTT 3.1.1 / 5.0 load generator built on Rust & Tokio**

**[English](#english)** · **[Русский](#русский)**

</div>

---

## English

### Why another generator?

When pushing multi-million message/sec MQTT loads, Erlang/BEAM-based generators like `emqtt_bench` often bottleneck on per-actor scheduling, heap GC, and per-message socket writes. `mqtt_bench_rs` eliminates those bottlenecks with a share-nothing Tokio architecture and TCP write batching, scaling cleanly across all CPU cores on both `x86_64` and `aarch64` (ARM64) Linux hosts.

### Performance

The project started after I discovered that the standard `emqtt_bench` load generator itself was becoming a bottleneck. On the same Orange Pi 5 Max, `emqtt_bench` v0.6.4 (Erlang/BEAM) reached approximately 149–170K msg/s at QoS 0 and 31K msg/s at QoS 1. The broker could process considerably more traffic, but the generator could not keep up. This led me to develop `mqtt_bench_rs` in Rust.

#### Measured throughput

All measurements used the same Orange Pi 5 Max as the load generator.

| Load generator | QoS | Payload | Throughput |
|---|---:|---:|---:|
| emqtt_bench (Erlang/BEAM) | 0 | — | 149–170K msg/s |
| emqtt_bench (Erlang/BEAM) | 1 | — | ~31K msg/s |
| mqtt_bench_rs (Rust) | 0 | 16 bytes | >4.5M msg/s |
| mqtt_bench_rs (Rust) | 1 | 16 bytes | 1.024M msg/s* |
| mqtt_bench_rs (Rust) | 0 | 7 bytes | >5.2M msg/s** |

\* QoS 1 throughput demonstrated in the LocalBro broker benchmark. This is a measured result, not the generator's maximum capacity.

\** A separate peak-throughput test. The 7-byte payload was chosen deliberately to reduce the amount of data transferred per message and investigate the message-rate limit. At over 5.2 million messages per second, the Gigabit Ethernet connection became the bottleneck. This result is network-limited, not the generator's computational ceiling.

At QoS 0, mqtt_bench_rs achieved approximately 27–30 times the throughput of emqtt_bench on the same hardware. These figures compare two specific implementations, not programming languages in general.

**Hardware:** Orange Pi 5 Max, 8-core ARM processor, 15 GiB RAM.

### Key Optimizations

- **Share-nothing per-core architecture:** Each OS worker thread (`-w`, defaults to all CPU cores) runs an isolated single-threaded Tokio runtime + `LocalSet`. Zero cross-thread work-stealing or mutex contention.
- **Zero-alloc hot-path & bitwise framing:** Pre-built wire `PUBLISH` templates (`PublishTemplate`), in-place `packet_id` and 8-byte monotonic timestamp patching, bitwise Variable Byte Integer (`VBI`) encoding/decoding, and `O(1)` buffer clearing.
- **TCP write batching:** Packs up to `--batch` messages (and `PUBACK`/`PUBREC`/`PUBREL`/`PUBCOMP` replies) into a single `write_all`.
- **Cache-line isolated stats & O(1) latency histogram:** `#[repr(align(64))]` per-worker atomic counters and a 64-bucket log2 latency histogram using `u64::leading_zeros()` for lock-free `p50` / `p95` / `p99` / `p99.9` / `max`.
- **Adaptive rate balancer (`--balance`):** Optional AIMD pacing controller in `pair` mode that lowers the publish rate after a sustained receive deficit and raises it gradually as send and receive rates converge.

### Build

```bash
cargo test --locked
cargo build --release --locked
```

#### Cross-compile for ARM64 (`aarch64`)

```bash
cargo build --release --target aarch64-unknown-linux-gnu
```

### Quick Start

```bash
# Build release binary
cargo build --release --locked

# Run a 15s pub/sub test against a local broker with latency stats
./target/release/mqtt_bench_rs pair --host 127.0.0.1 -p 1883 -c 64 -t 'a/%i' -q 0 -s 16 --latency -d 15
```

#### Modes

| Mode | Description |
|---|---|
| `pub` | Publishers only: sends messages to the topic pattern (`-t`) at the target or unlimited rate. |
| `sub` | Subscribers only: connects, subscribes to `-t`, and counts incoming messages (and latency if `--latency`). |
| `pair` | Combined publishers and subscribers: each client both publishes and receives on `-t` (use `-t 'a/%i'` for 1:1 delivery checks and `--drain` summary). |
| `conn` | Connections only: opens `-c` MQTT connections and holds them (useful for connection-rate and memory-per-client tests). |

### Usage

```bash
# QoS 0 max throughput (64 pub/sub pairs, 16B payload, batch 128, 3 min, latency)
./target/release/mqtt_bench_rs pair --host 127.0.0.1 -p 1883 -V 4 -c 64 -t 'a/%i' -q 0 -s 16 -b 128 --latency -d 180

# QoS 1 with inflight=64
./target/release/mqtt_bench_rs pair --host 127.0.0.1 -p 1883 -V 4 -c 64 -t 'a/%i' -q 1 -F 64 -s 16 -b 32 --latency -d 180

# QoS 2 with TLS (self-signed cert)
./target/release/mqtt_bench_rs pair --host 127.0.0.1 -p 8883 -S --insecure -V 4 -c 64 -t 'a/%i' -q 2 -F 64 -s 16 -b 32 --latency -d 180

# Auto-balanced QoS 0
./target/release/mqtt_bench_rs pair --host 127.0.0.1 -p 1883 -V 4 -c 64 -t 'a/%i' -q 0 -s 16 -b 128 --latency --balance -d 30
```

In `pair` mode the generator stops publishing at the end of the timed interval and waits up to five seconds for outstanding messages. JSON output includes `drain_s`, `final_pub_msgs`, `final_recv_msgs`, and `unreceived_msgs`. The throughput and latency fields cover the timed interval. Compare sent and received counts with a unique topic per client (`-t a/%i`), so each publish has one expected delivery.


### Coordinated start for pair benchmarks

For a large number of connections, `--preconnect` waits until every client has received both CONNACK and SUBACK before the timed benchmark begins. With a fixed global publish rate (`-r`), initial batches are spread deterministically across one pacing interval instead of producing a synchronized burst. The default timeout is 45 seconds; `--preconnect-timeout SECONDS` also enables the barrier and sets a custom timeout. If any connection or subscription fails, or the timeout expires, the run exits nonzero without starting the measurement. For longer timeouts increase MQTT keepalive (`-k`) or set it to zero. Without these options, the original per-client startup and measurement behavior is unchanged.

```bash
# 4096 connected clients, unique topics, controlled aggregate rate
./target/release/mqtt_bench_rs pair --host 127.0.0.1 -p 1883 -V 4 -c 4096 -w 4 -R 2048 -t 'a/%i' -q 0 -s 16 -b 32 -r 1000000 --preconnect --latency -d 25 --json
```

### Reproducible Broker Benchmark Script

`scripts/bench_broker.py` is **broker-agnostic** — it works with any MQTT broker (`Mosquitto`, `FlashMQ`, `NanoMQ`, `EMQX`, `Mochi`, `Rumqttd`, `LocalBro`, etc.). It runs `QoS 0`, `QoS 1`, and `QoS 2` benchmarks (locally or via SSH on a remote generator), samples the broker's `/proc/<pid>` CPU%, RSS, and open file descriptors every second, and outputs a Markdown table and JSON summary:

```bash
# Local run against any broker via --broker-cmd
python3 scripts/bench_broker.py \
  --name "Mosquitto" \
  --broker-host 127.0.0.1 \
  --port 1883 \
  --broker-cmd "mosquitto -c /tmp/mosquitto.conf" \
  --duration 180 \
  --out-json results.json

# Remote generator via SSH + attach to an already running broker by PID
python3 scripts/bench_broker.py \
  --name "EMQX" \
  --pid $(pgrep -n beam.smp) \
  --broker-host 192.168.1.10 \
  --port 1883 \
  --ssh-target user@generator-host \
  --bench-bin './mqtt_bench_rs'
```

---

## Русский

### Зачем ещё один генератор?

При нагрузочном тестировании на миллионы сообщений в секунду генераторы на Erlang/BEAM (`emqtt_bench`) часто упираются в планировщик акторов, сборщик мусора и поштучные записи в сокет. `mqtt_bench_rs` убирает эти накладные расходы за счёт share-nothing архитектуры на Tokio и TCP-батчинга, линейно масштабируясь на все ядра CPU как на `x86_64`, так и на `aarch64` (ARM64) Linux.

### Производительность

Проект появился после того, как выяснилось, что стандартный генератор нагрузки `emqtt_bench` сам становится узким местом. На том же Orange Pi 5 Max `emqtt_bench` v0.6.4 (Erlang/BEAM) достигал примерно 149–170 тыс. сообщ./с при QoS 0 и 31 тыс. сообщ./с при QoS 1. Брокер мог обрабатывать значительно больше, но генератор не успевал. Поэтому был разработан `mqtt_bench_rs` на Rust.

#### Результаты измерений

Все измерения выполнены с одним и тем же генератором нагрузки на Orange Pi 5 Max.

| Генератор нагрузки | QoS | Payload | Пропускная способность |
|---|---:|---:|---:|
| emqtt_bench (Erlang/BEAM) | 0 | — | 149–170 тыс. сообщ./с |
| emqtt_bench (Erlang/BEAM) | 1 | — | ~31 тыс. сообщ./с |
| mqtt_bench_rs (Rust) | 0 | 16 байт | >4,5 млн сообщ./с |
| mqtt_bench_rs (Rust) | 1 | 16 байт | 1,024 млн сообщ./с* |
| mqtt_bench_rs (Rust) | 0 | 7 байт | >5,2 млн сообщ./с** |

\* Результат QoS 1 получен при тестировании брокера LocalBro и не является пределом возможностей генератора.

\** Отдельный тест пиковой скорости. Размер 7 байт выбран специально, чтобы уменьшить объём передаваемых данных и исследовать предел скорости сообщений. При скорости свыше 5,2 млн сообщ./с узким местом стало гигабитное Ethernet-соединение. Результат ограничен сетью, а не вычислительными возможностями генератора.

При QoS 0 mqtt_bench_rs показал примерно в 27–30 раз более высокую скорость, чем emqtt_bench на том же оборудовании. Эти цифры сравнивают две конкретные реализации, а не языки программирования в целом.

**Оборудование:** Orange Pi 5 Max, 8-ядерный процессор ARM, 15 GiB RAM.

### Ключевые оптимизации

- **Share-nothing архитектура:** каждый рабочий поток ОС (`-w`, по умолчанию равен числу ядер CPU) поднимает свой независимый однопоточный Tokio runtime (`current_thread` + `LocalSet`). Никакого work-stealing и блокировок между потоками.
- **Zero-alloc горячий путь и битовый разбор:** заранее собранные шаблоны `PUBLISH` (`PublishTemplate`), обновление `packet_id` и 8-байтного монотонного timestamp на месте (без аллокаций), побитовое кодирование/декодирование Variable Byte Integer (`VBI`) и очистка буфера за `O(1)`.
- **TCP-батчинг:** упаковка до `--batch` сообщений (и ответных `PUBACK`/`PUBREC`/`PUBREL`/`PUBCOMP`) в один системный вызов `write_all`.
- **Изолированная статистика и O(1) гистограмма задержек:** счётчики с выравниванием по кэш-линии (`#[repr(align(64))]`) и 64-бакетная логарифмическая гистограмма на `u64::leading_zeros()` для lock-free расчёта `p50` / `p95` / `p99` / `p99.9` / `max`.
- **Адаптивный балансир (`--balance`):** встроенный AIMD-регулятор для режима `pair`, который снижает скорость отправки при устойчивом отставании приёма и постепенно повышает её, когда скорости сравниваются.

### Сборка

```bash
cargo test --locked
cargo build --release --locked
```

#### Кросс-компиляция под ARM64 (`aarch64`)

```bash
cargo build --release --target aarch64-unknown-linux-gnu
```

### Быстрый старт

```bash
# Собрать релизный бинарник
cargo build --release --locked

# Запустить 15-секундный тест pub/sub к локальному брокеру с замером задержки
./target/release/mqtt_bench_rs pair --host 127.0.0.1 -p 1883 -c 64 -t 'a/%i' -q 0 -s 16 --latency -d 15
```

#### Режимы работы

| Режим | Описание |
|---|---|
| `pub` | Только публикаторы: отправляют сообщения в топик по шаблону `-t` (с лимитом `-r` или без). |
| `sub` | Только подписчики: подключаются, подписываются на `-t` и считают входящие сообщения (и latency с `--latency`). |
| `pair` | Совмещённые пары pub/sub: каждый клиент и отправляет, и принимает сообщения на `-t` (с `-t 'a/%i'` удобно проверять доставку 1:1 и дренаж). |
| `conn` | Только соединения: открывает `-c` MQTT-клиентов и удерживает их (для проверки скорости подключений и памяти на клиент). |

### Примеры запуска

```bash
# Максимальный QoS 0 (64 пары pub/sub, payload 16B, батч 128, 3 минуты, замер latency)
./target/release/mqtt_bench_rs pair --host 127.0.0.1 -p 1883 -V 4 -c 64 -t 'a/%i' -q 0 -s 16 -b 128 --latency -d 180

# QoS 1 с окном inflight=64
./target/release/mqtt_bench_rs pair --host 127.0.0.1 -p 1883 -V 4 -c 64 -t 'a/%i' -q 1 -F 64 -s 16 -b 32 --latency -d 180

# QoS 2 по TLS (самоподписанный сертификат)
./target/release/mqtt_bench_rs pair --host 127.0.0.1 -p 8883 -S --insecure -V 4 -c 64 -t 'a/%i' -q 2 -F 64 -s 16 -b 32 --latency -d 180

# Автобалансировка QoS 0
./target/release/mqtt_bench_rs pair --host 127.0.0.1 -p 1883 -V 4 -c 64 -t 'a/%i' -q 0 -s 16 -b 128 --latency --balance -d 30
```

В режиме `pair` генератор завершает отправку по окончании замера и ждёт оставшиеся сообщения до пяти секунд. В JSON для этого есть поля `drain_s`, `final_pub_msgs`, `final_recv_msgs` и `unreceived_msgs`. Скорость и задержка рассчитываются за интервал замера. Для сравнения числа отправок и доставок задайте отдельный топик на клиента (`-t a/%i`), чтобы каждой публикации соответствовала одна доставка.


### Согласованный старт в режиме pair

Для большого числа соединений `--preconnect` ждёт CONNACK и SUBACK всех клиентов до запуска таймера измерения. При заданной общей скорости публикации (`-r`) первые батчи детерминированно распределяются по одному интервалу отправки вместо синхронного всплеска. Тайм-аут по умолчанию 45 секунд; `--preconnect-timeout СЕКУНДЫ` также включает барьер и задаёт собственный тайм-аут. При ошибке подключения, подписки или истечении тайм-аута тест завершается с ненулевым кодом до начала измерения. Для длинного тайм-аута увеличьте MQTT keepalive (`-k`) или установите его в 0. Без этих опций прежнее поведение запуска и измерения не меняется.

```bash
# 4096 подключённых клиентов, отдельные топики, ограниченная общая скорость
./target/release/mqtt_bench_rs pair --host 127.0.0.1 -p 1883 -V 4 -c 4096 -w 4 -R 2048 -t 'a/%i' -q 0 -s 16 -b 32 -r 1000000 --preconnect --latency -d 25 --json
```

### Скрипт воспроизводимого тестирования

`scripts/bench_broker.py` работает с **любым MQTT-брокером** (`Mosquitto`, `FlashMQ`, `NanoMQ`, `EMQX`, `Mochi`, `Rumqttd`, `LocalBro` и др.). Он автоматически прогоняет `QoS 0`, `QoS 1` и `QoS 2` (локально или по SSH на отдельном генераторе), раз в секунду снимает `CPU%`, `VmRSS` и число открытых дескрипторов брокера из `/proc/<pid>` и выводит готовую Markdown-таблицу и JSON:

```bash
# Локальный запуск любого брокера через --broker-cmd
python3 scripts/bench_broker.py \
  --name "Mosquitto" \
  --broker-host 127.0.0.1 \
  --port 1883 \
  --broker-cmd "mosquitto -c /tmp/mosquitto.conf" \
  --duration 180 \
  --out-json results.json

# Удалённый генератор по SSH + подключение к уже запущенному брокеру по PID
python3 scripts/bench_broker.py \
  --name "EMQX" \
  --pid $(pgrep -n beam.smp) \
  --broker-host 192.168.1.10 \
  --port 1883 \
  --ssh-target user@generator-host \
  --bench-bin './mqtt_bench_rs'
```
