# Benchmarks

NameoKV against the reference server 8.6, on the same machine, measured with
`redis-benchmark`. These are the numbers of one laptop on one day; run
[scripts/bench.sh](../scripts/bench.sh) on your own hardware before relying
on them:

```bash
scripts/bench.sh nameokv=target/release/nameokv-server reference=$(which redis-server)
```

## Setup

- Apple M3 Max (14 cores), macOS, 2026-12-08. NameoKV 0.1.0, release build; the reference server 8.6.2 from Homebrew.
- Each server alone, persistence off (`--save ""`, no AOF), default settings
  otherwise (the reference server with its default single I/O thread).
- `redis-benchmark` on the same machine: 50 connections, 4 client threads
  (one client thread is the bottleneck otherwise), random keys out of 1M.
- Client and server share the CPU, so absolute numbers are lower than on two
  machines; the comparison is what matters.

## Throughput

Without pipelining, every connection waits for its reply before sending the
next command, so throughput is 50 connections divided by the round trip.
NameoKV answers on all cores, which shortens the round trip:

| Test | NameoKV req/s | Reference req/s | NameoKV p99 ms | Reference p99 ms |
|---|---:|---:|---:|---:|
| `SET` | 105,000 | 77,000 | 0.57 | 0.91 |
| `GET` | 105,000 | 82,000 | 0.56 | 0.87 |
| `INCR` | 105,000 | 74,000 | 0.56 | 1.02 |
| `LPUSH` | 105,000 | 74,000 | 0.56 | 0.90 |
| `RPOP` | 105,000 | 80,000 | 0.56 | 0.87 |
| `SADD` | 105,000 | 82,000 | 0.57 | 0.87 |
| `HSET` | 105,000 | 80,000 | 0.56 | 0.89 |
| `ZADD` | 105,000 | 73,000 | 0.57 | 0.99 |
| `LRANGE` (100 elements) | 91,000 | 62,000 | 1.30 | 1.13 |
| `MSET` (10 keys) | 91,000 | 57,000 | 1.26 | 1.38 |

With 16 commands pipelined per connection (5M requests per test), the
server's own work dominates. Results are mixed: NameoKV is ahead on lists and
sorted sets, the reference server on `GET` and `INCR`, and the reference
server's tail latency is steadier:

| Test (`-P 16`) | NameoKV req/s | Reference req/s | NameoKV p99 ms | Reference p99 ms |
|---|---:|---:|---:|---:|
| `SET` | 741,000 | 714,000 | 2.43 | 1.73 |
| `GET` | 769,000 | 833,000 | 1.82 | 1.44 |
| `INCR` | 769,000 | 833,000 | 1.90 | 1.48 |
| `LPUSH` | 1,176,000 | 833,000 | 1.70 | 1.50 |
| `RPOP` | 1,248,000 | 833,000 | 1.64 | 1.44 |
| `SADD` | 740,000 | 741,000 | 5.18 | 1.76 |
| `HSET` | 714,000 | 690,000 | 2.06 | 1.85 |
| `ZADD` | 476,000 | 308,000 | 3.06 | 5.30 |

Run to run, these move by about 10%.

## Latency while the keyspace grows

One client sets 4M new keys back to back, so the keyspace table doubles
several times underneath it. NameoKV resizes incrementally (a few slots per
write), so no single write pays for a whole resize:

| | p50 ms | p99 ms | max ms (4 runs) |
|---|---:|---:|---:|
| NameoKV | 0.039 | 0.055–0.063 | 2.5–6.4 |
| Reference | 0.039 | 0.047–0.055 | 3.5–10.6 |

The maxima are similar for both servers and change from run to run: on a
busy laptop they're scheduler noise rather than resize pauses. On a quieter
run earlier in development, NameoKV's maximum was 0.25 ms against the
reference server's 1.1 ms.

## Memory per key

`used_memory` growth while adding 1M string keys (`key:1` ... `key:1000000`):

| Value size | NameoKV bytes/key | Reference bytes/key |
|---|---:|---:|
| 8 bytes | 90–107 | 62 |
| 100 bytes | 182–199 | 158 |

NameoKV uses more memory per key: the reference server packs small keys and
values into one allocation, which NameoKV doesn't do yet. The range depends
on where 1M keys falls relative to a table resize. With `maxmemory` set, the
same limit holds somewhat fewer keys.

## Static Linux build

The release binaries for Linux are static (musl), with mimalloc as the
allocator because musl's own is slow under many threads. On a GitHub
Actions runner (4 vCPUs, `ubuntu-latest`), the static build and a normal
glibc build are within noise of each other:

| Test | glibc build req/s | static build req/s |
|---|---:|---:|
| `SET -P16` | 475,000 | 488,000–498,000 |
| `GET -P16` | 496,000–510,000 | 510,000–525,000 |
| `GET` | 52,000 | 52,000–54,000 |

The release workflow reruns this comparison on every manual run (job
`benchmark`, results in the job summary).
