# Benchmarks

NameoKV against Redis, Valkey and Dragonfly on one benchmark machine
(below), and against the reference server 8.6 on a laptop (further down).
These are one machine's numbers on one day; run
[scripts/bench.sh](../scripts/bench.sh) on your own hardware before relying
on them:

```bash
scripts/bench.sh nameokv=target/release/nameokv-server reference=$(which redis-server)
```

## Summary

From the full run of 2026-12-09 (details below): one server on 8 cores,
200 client connections. "Pipelined" means 16 commands in flight per
connection. Redis and Valkey are counted with their default single I/O
thread and with `io-threads 8`.

| NameoKV's throughput against | Redis | Redis io8 | Valkey io8 | Dragonfly |
|---|---:|---:|---:|---:|
| Cache (GET/SET 10:1) | 7.7x | +19% | +14% | +7% |
| Cache, pipelined | 5.5x | 2.1x | 2.1x | 1.4x |
| Queue (LPUSH+RPOP) | 6.7x | +11% | +9% | +6% |
| Queue, pipelined | 5.8x | 2.5x | 3.4x | 1.6x |

**As a cache.** Below its peak, every server answers in about 0.2-0.3 ms
at the 99th percentile, so a site that isn't pushing its cache hard sees
no difference in response time. What changes is how much one server
carries: 1.2M requests a second without pipelining, where single-threaded
Redis stops at 160k; with pipelining (`mget`, client pipelines) 7.6M,
twice Valkey with 8 I/O threads. Past 1,000 connections its p99 stays at
1.5 ms unpipelined (Redis 7.4 ms) and 2.5-5.3 ms pipelined (Redis
13-19 ms).

**As a queue.** Against Redis as it ships (one I/O thread), the queue
case runs 6-7x faster; against the multi-threaded servers, 6-11% faster
unpipelined and 1.6-3.4x pipelined. That case spreads the traffic over
1,000 lists. A queue whose producers and workers all use one list is one
hot key, which this run didn't measure for lists; on a single hot set or
sorted set NameoKV was 40-50% of the fastest server when pipelined, and
level or ahead of the multi-threaded servers on the set unpipelined (see
"Where NameoKV is behind").

**Overall.** For commands on many keys (strings, lists, hashes, `MSET`,
Lua, AOF writes) NameoKV was the fastest of the four: up to 22% ahead of
the next one unpipelined (level on AOF writes), 1.2-2x pipelined, and 2-8x
single-threaded Redis. Pipelined `MULTI`/`EXEC`, behind in that run, leads
since 2026-12-12 (`f581380`, in 0.1.1: 5.8M ops/s against 3.6M for
Dragonfly; see "Transactions in parallel" below). Loading a large RDB,
also behind then, takes a sixth of the time since `0c900f4` (1.45 s
against 6.6-9.1 s; "Loading an RDB in parallel"). One hot key pipelined,
behind then, runs 2.2-2.9x faster on a laptop since `730ebd9` ("One hot
key: commands queue for the stripe's holder"; hizir numbers to come). It
was behind in memory per string key (~20% more than Redis); since
`ab9c772` the gap is ~10% by `used_memory` on a laptop ("Memory per
string key: short keys and values inline"; hizir numbers to come).
The slow single requests it seemed to have while the keyspace grows were
the client's, not the server's (see "Latency while the keyspace grows").

## Against the other Redis alternatives (2026-12-20)

The servers on topselfhosted's `/alternatives/redis/` page, on hizir with
the `getset` workload of `bench/compare/` (same pinning as above): GET:SET
10:1, 32 B values, 1M keys, 200 connections, 3 runs of 30 s, median.
NameoKV is the 0.1.3 release. Every server has 8 threads; persistence is
off, PikiwiDB, Kvrocks and SableDB keep RocksDB on `/dev/shm`, Kvrocks and
SableDB with the WAL off. KeyDB, Kvrocks and Garnet run from their
official images with `--network host`. Results:
`bench/compare/results/2026-12-20-alts/`.

| | ops/s, no pipelining | p99 ms | ops/s, `-P 16` | p99 ms |
|---|---:|---:|---:|---:|
| **NameoKV 0.1.3** | **1.16M** | **0.27** | 7.24M | **0.61** |
| Valkey 9.2.1 io8 | 1.06M | 0.28 | 3.77M | 1.37 |
| Redis 8.12.2 io8 | 1.01M | 0.38 | 3.58M | 1.07 |
| Garnet 2.2.15 | 861k | 0.76 | **7.41M** | 1.34 |
| PikiwiDB 4.0.4 | 743k | 0.97 | 1.79M | 2.65 |
| SableDB `e93b797` | 706k | 0.39 | 1.59M | 3.66 |
| Kvrocks 2.17.0 | 694k | 0.57 | 2.01M | 2.78 |
| KeyDB 6.3.4 | 285k | 12.03 | 1.75M | 3.77 |
| Valkey (one thread) | 167k | 2.29 | 1.62M | 3.87 |
| Redis (one thread) | 157k | 2.43 | 1.38M | 4.54 |

- NameoKV leads without pipelining (+10% over Valkey io8, 1.6x SableDB)
  and has the lowest p99 in both columns. With `-P 16` Garnet is 2% ahead
  (its runs spread ±2.4%), at twice NameoKV's p99; SableDB is 4.5x behind.
- The RocksDB servers (PikiwiDB, SableDB, Kvrocks) use all 8 cores and
  land at 0.6-0.75x NameoKV unpipelined and 0.22-0.28x pipelined, even
  with their data on tmpfs.
- KeyDB's unpipelined runs varied by ±10% and its p99 was 12 ms.
- Client CPU stayed at or below 62% in every row.
- A first try on the M3 Max laptop was useless: every server capped at
  ~100k requests/s there (see `bench/macos/README.md`).

### Why Garnet is ahead with pipelining (2026-12-20)

GET:SET 10:1 with `-P 16`, 200 connections, 10 s under `perf stat` and
`perf trace -s` (`fab bench-perfstat`, `bench/compare/perfstat.sh`), then
a `perf record` of v0.1.3 built with frame pointers (`fab bench-build
--ref v0.1.3`, `fab bench-profile`):

| per request | NameoKV 0.1.3 | Garnet 2.2.15 | Valkey 9.2.1 io8 |
|---|---:|---:|---:|
| ops/s in this window | 6.92M | 7.50M | 3.74M |
| cores busy (of 8) | 7.97 | 7.05 | 7.98 |
| CPU time | 1,151 ns | 941 ns | 2,131 ns |
| instructions | 5,067 | 3,499 | 13,345 |
| cycles | 4,160 | 3,548 | 8,568 |
| system calls | 0.125 | 0.232 | 0.136 |
| context switches | 0.000 | 0.022 | 0.000 |

- Not the network: NameoKV makes one `recvfrom` and one `sendto` per
  16-command batch (0.125 per request), half of Garnet's calls
  (`recvfrom` 56%, `sendto` 28%, `epoll_wait` 9%, `sched_yield` 7%).
- It is the work per command: NameoKV runs 45% more instructions per
  request than Garnet and is out of CPU, while Garnet still has a core
  free. Unpipelined, the per-request network cost hides this and NameoKV
  leads; batching 16 commands per read leaves the per-command cost.
- Where NameoKV's cycles go (self time, v0.1.3): the actual lookup and
  store (`Table::find`, `Part::get`, `string::set`) are ~10%; kernel,
  mostly the loopback TCP send that also delivers to the client, ~34%
  inclusive. Per-command overhead is ~40%:
  - dispatch and bookkeeping ~23%: `execute_command` 12% self
    (uppercasing the name into a new `Vec`, statistics with a clock read,
    `note_client_state`'s eight atomic stores for CLIENT LIST),
    `execute_args` 3.7%, `arity` 2.0%, `introspect::{slot, slot_meta,
    command_index, stripe_mask}` 3.5%, `memcmp` 1.5% (commands matched by
    name, one string compare after another);
  - `run_shared` 9.4% self, plus stripe locking ~3.5% (`StripeMask`, a
    `Vec<MutexGuard>` per command, `StripeView` drop);
  - parsing into owned arguments ~6% (`parse_command`, `blob`, `memcpy`,
    `Frame` drop) and allocation ~5% (mimalloc `malloc`/`free`: the
    argument `Vec`s, the name, the reply `Frame`);
  - `notify::Scope::flush` 0.7% with notifications off.
- Garnet's design avoids exactly these (its `RespServerSession` and
  `website/docs/dev/processing.md`): it parses commands in place from the
  receive buffer (pointers, no copies), finds the command with a fast
  parse into an enum, writes replies straight into the send buffer
  (`dcurr`), enters epoch protection and records metrics once per batch,
  and Tsavorite's hash index takes no lock per operation.
- What would close the gap: a fast path for single-key commands that
  borrows arguments from the input buffer, dispatches on a command id
  computed once, encodes the reply straight into `output`, locks one
  stripe without a `Vec`, and moves statistics and CLIENT LIST state to
  once per batch. Halving the per-command overhead is ~20% of the cycles,
  ~+25% pipelined (9M requests/s, ahead of Garnet). See `TODO.md`.
- First step (`13bcb78`, 2026-12-20): looking the command up once per call
  instead of three times and taking its uppercase name from a table cut
  instructions per request from 5,267 to ~4,845 and gave +2-4.5%
  (7.03-7.23M); the rest is in `TODO.md`.
- Then (`a43d80b`, 2026-12-21): the coarse clock for access stamps and
  client idle times from the time stamp counter instead of the vDSO
  (7.7% of cycles): ~4,720 instructions per request, 7.14M on average.
  A handler table in place of `dispatch`'s name match was tried and
  reverted: no change in instructions, rustc already compiles the match
  to a jump.
- Then (`f37ea82`, 2026-12-21): each connection parses commands into
  argument buffers it reuses, so a command no longer allocates its
  arguments: ~4,355 instructions per request, 7.43M on average (3 runs)
  against 7.52M for Garnet measured right after: about 1% apart, within
  the run-to-run spread (was ~7% at the start of this work).
- Tried after that and reverted, as no change was measurable (3 runs
  each): reading the coarse clock once per batch, and fixed status
  replies without an allocation. See `TODO.md`.

## Comparison with Redis, Valkey and Dragonfly (full run, 2026-12-09)

Made with [bench/compare/](../bench/compare/README.md) (scripts, settings
and every command line are there). Every case is 3 runs of 60 s after a
10 s warm-up; the tables give the median. Run to run, nearly every case
moved by 2% or less. Raw CSVs, with each run's command lines and server
versions, in `bench/compare/results/2026-12-09/` (`memory.csv` and
`startup.csv` there also hold earlier same-day sessions: the full run is
their last 198 and 36 rows).

**Machine.** hizir: AMD Ryzen AI Max+ 395 (16 cores, 32 threads, two CCDs),
30 GB, Ubuntu 26.04, kernel 7.1, governor `performance`, THP `madvise`. The
server is pinned to 8 cores of one CCD (`taskset -c 0-7`), memtier_benchmark
2.6.2 to the other CCD. Client CPU stayed under 60% in every case. One
unrelated process used ~0.7 of a core during most workloads (not pinned
away from the server's cores).

**Servers.** Redis 8.12.2 and Valkey 9.2.1 built from source (jemalloc),
each with the default single I/O thread and with `io-threads 8`; Dragonfly
v2.1 with `--proactor_threads=8`; NameoKV 0.1.0 (`3f54edd`, static musl
build, 8 connection threads: one per CPU it may use). Persistence off
unless stated, no `maxmemory`, fresh process per workload.

### GET/SET (10:1, 32 B values, 1M keys, 200 connections)

| | Redis | Redis io8 | Valkey | Valkey io8 | Dragonfly | NameoKV |
|---|---:|---:|---:|---:|---:|---:|
| ops/s, no pipelining | 158k | 1.02M | 165k | 1.06M | 1.13M | **1.21M** |
| p99 ms | 1.50 | 0.38 | 1.56 | 0.26 | 0.28 | 0.26 |
| ops/s, `-P 16` | 1.39M | 3.54M | 1.65M | 3.69M | 5.37M | **7.61M** |
| p99 ms | 4.48 | 1.09 | 3.79 | 1.12 | 1.01 | 0.57 |

The other GET/SET cases (1:1, 50 to 1,000 connections, 10M keys, 1 KB
values) rank the same way: NameoKV leads every one of the 36, by 5-14%
without pipelining and by 1.3-2x over Dragonfly with `-P 16`; its p99
with 1,000 pipelined connections is 2.5-5.3 ms, the others' 5.3-19 ms.
All 36 are in `getset.csv` (render it with `bench/compare/render.py`).

### Latency at a fixed rate (GET/SET 10:1, no pipelining, 200 connections)

Each server at 50% and 80% of its own peak:

| | Redis | Redis io8 | Valkey | Valkey io8 | Dragonfly | NameoKV |
|---|---:|---:|---:|---:|---:|---:|
| peak ops/s | 163k | 1.04M | 165k | 1.06M | 1.09M | 1.17M |
| p99 ms at 50% | 0.19 | 0.24 | 0.18 | 0.26 | 0.23 | 0.21 |
| p99 ms at 80% | 0.18 | 0.28 | 0.24 | 0.29 | 0.29 | 0.27 |

### Data types (ops/s, 200 connections)

| Case | Redis | Redis io8 | Valkey | Valkey io8 | Dragonfly | NameoKV |
|---|---:|---:|---:|---:|---:|---:|
| LPUSH+RPOP, 1000 lists | 176k | 1.06M | 176k | 1.07M | 1.10M | **1.17M** |
| HSET+HGET | 161k | 1.05M | 164k | 1.07M | 1.06M | **1.15M** |
| ZADD+ZRANGEBYSCORE, one 1M-member key | 148k | **742k** | 132k | 492k | 526k | 463k |
| SADD+SISMEMBER, one 1M-member key | 168k | 1.04M | 174k | 1.08M | 877k | **1.12M** |
| MSET 10 keys | 131k | 441k | 127k | 372k | 473k | **576k** |
| EVALSHA (INCR+EXPIRE) | 145k | 763k | 146k | 677k | 854k | **895k** |
| MULTI + 5 commands + EXEC | 164k | 997k | 167k | **1.06M** | 1.01M | 955k |
| *with `-P 16`:* | | | | | | |
| LPUSH+RPOP | 1.45M | 3.34M | 1.40M | 2.47M | 5.18M | **8.44M** |
| HSET+HGET | 1.33M | 3.39M | 1.25M | 2.23M | 4.60M | **6.68M** |
| ZADD+ZRANGEBYSCORE, one key | 689k | **1.07M** | 439k | 472k | 552k | 536k |
| SADD+SISMEMBER, one key | 1.20M | 3.37M | 1.27M | **3.39M** | 1.82M | 1.34M |
| MSET 10 keys | 400k | 522k | 340k | 418k | 700k | **819k** |
| EVALSHA (INCR+EXPIRE) | 695k | 987k | 630k | 763k | 2.38M | **2.75M** |
| MULTI + 5 commands + EXEC | 1.33M | 2.95M | 1.41M | 2.48M | **3.51M** | 1.24M |

Ops/s counts commands (a MULTI/EXEC transaction is 7).

#### Where NameoKV is behind


- **MULTI/EXEC, pipelined** (in this run, release 0.1.0): below even
  single-threaded Redis. A transaction took the whole keyspace
  exclusively, so the 8 threads took turns (1.75 cores used). Unpipelined
  it was 90% of Valkey io8. Fixed after the release: see "Transactions in
  parallel (2026-12-12)".
- **One hot key, pipelined** (the single set or sorted set every
  connection writes to): all traffic goes through that key's lock, and the
  threads spend their time handing it over (about 2 cores used). Valkey
  io8 runs commands on one thread, so it pays nothing for that, and
  Redis io8 leads the sorted set. With the keys spread out (the list and
  hash cases), NameoKV leads.

### With AOF (`appendfsync everysec`, SET, 32 B, 200 connections)

| | Redis | Redis io8 | Valkey | Valkey io8 | Dragonfly | NameoKV |
|---|---:|---:|---:|---:|---:|---:|
| ops/s | 152k | 787k | 158k | 824k | n/a (no AOF) | **827k** |
| p99 ms | 2.48 | 0.65 | 2.37 | 2.19 | | 0.38 |
| ops/s, `-P 16` | 974k | 1.35M | 1.17M | 1.81M | n/a | **2.81M** |
| p99 ms | 6.40 | 3.12 | 5.31 | 4.45 | | 2.91 |

### Memory per key and startup

RSS bytes per key, `used_memory` in brackets (1M keys each; strings 10M):

| | Redis | Valkey | Dragonfly | NameoKV |
|---|---:|---:|---:|---:|
| strings, 32 B values | 106 (105) | **81** (78) | 86 (85) | 127 (118) |
| hashes, 10 x 32 B fields | 505 (501) | 511 (504) | 528 (513) | **499** (453) |
| sets, 10 x 32 B members | **443** (437) | 449 (440) | 651 (641) | 497 (424) |
| sets, 10 integers | **102** (101) | 108 (104) | 118 (113) | 154 (134) |
| sorted sets, 10 x 32 B members | **443** (437) | 449 (440) | 457 (449) | 501 (438) |
| load a 2.4 GB RDB (20M keys), seconds | 7.8 | 9.0 | **6.6** | 9.4 |

By `used_memory` NameoKV is level with or below Redis for hashes, sets and
sorted sets; its RSS sits 45-75 bytes per key above `used_memory`
(allocator pages), where the others' gap is under 20.
Strings and integer sets, whose values are small, show the per-key
overhead most: about 13 bytes more than Redis per string key by
`used_memory`, 20 more in RSS. The RDB was written by NameoKV (RDB 11):
Redis 8.12 writes RDB 17, which neither Valkey 9.2 nor NameoKV loads.

### Latency while the keyspace grows (2026-12-11)

One client (no pipelining) sets 4M new keys back to back with
`redis-benchmark`, so each server's main table resizes several times
underneath it; a fresh server per run, 4 runs each, same pinning as above,
machine otherwise idle (load 0.8). NameoKV `58ea6fb`. Made with
`fab bench-grow` (`bench/compare/grow.sh`); raw CSV
`bench/compare/results/2026-12-11/grow.csv`:

| | p50 ms | p99 ms | max ms, per run |
|---|---:|---:|---|
| Redis 8.12 | 0.015 | 0.023 | 1.95, 2.85, 2.42, 2.49 |
| Valkey 9.2 | 0.015 | 0.023 | 1.56, 2.80, 1.94, 1.77 |
| NameoKV | 0.015 | 0.023 | 9.91, 13.39, 3.82, 2.82 |

The median and the 99th percentile are the same for all three. The single
slowest request looked worse for NameoKV, but a closer look (2026-12-13)
puts that on the client: rerun the same way, the same build's maximum was
5.1, 1.8 and 1.8 ms (`0c900f4`: 1.6, 1.4, 2.4; Redis 2.2, 1.8, 2.7), and
`bench/compare/grow-probe.py`, a client that times every request and
counts the slow ones, found no stall in the server:

| 4M SETs, one client | over 0.5 ms | over 1 ms | max ms |
|---|---:|---:|---:|
| Redis 8.12 | 333 | 311 | 2.21 |
| NameoKV `58ea6fb` (0.1.0) | 16 | 4 | 1.44 |
| NameoKV `0c900f4` | 18 | 5 | 1.21 |

Redis's slow requests come every ~100 ms at ~1.05 ms each, while its
table rehashes in the background; NameoKV's are scattered, with no
pattern in time or key count. Raw output:
`bench/compare/results/dev-perf/grow-probe-0c900f4.txt`. NameoKV resizes
its tables a few slots per write, so no write waits for a whole table.

### Loading an RDB in parallel (2026-12-12)

Loading was one thread: decode a key, insert it, next; then the checksum
over the whole file, one byte at a time. Since `0c900f4` the decoding
thread (the format can only be read in order) hands each key to one of up
to 8 workers by its stripe, so the table inserts and allocations, most of
the work, run in parallel, and the checksum runs on another thread
meanwhile, eight bytes per step. Files under 4 MB still load on one
thread.

`--workload startup` (the same 2.4 GB RDB written by NameoKV, 20M keys of
100 B, warm page cache; time from start to the first PONG), 3 runs each;
raw CSV `bench/compare/results/dev-perf/startup-rivals-0c900f4.csv`:

| | NameoKV 0.1.0 | NameoKV `0c900f4` | Redis | Valkey | Dragonfly |
|---|---:|---:|---:|---:|---:|
| seconds, median | 9.77 | **1.45** | 7.94 | 9.05 | 6.64 |
| runs | 11.80, 9.77, 9.00 | 1.45, 1.37, 1.46 | 7.60, 8.08, 7.94 | 8.84, 9.05, 9.08 | 6.37, 6.64, 6.72 |

6.7x the release, 4.6x Dragonfly. On a laptop (M3 Max, 3.0 GB, 25.3M
keys) 15-19 s became 2.3-2.5 s.

### Memory per string key: short keys and values inline (2026-12-15)

Three changes, none of which grows anything:

- A key of up to 15 bytes is stored inline in the 16 bytes its pointer
  took (`9fd922c`); before, every key was a separate allocation. Most keys
  are that short (`user:12345`, `memtier-1234567`).
- A string value of up to 15 bytes is stored inline in the 24 bytes of
  its `Vec` (`0a2f430`), and a value is still 24 bytes. Counters, flags and
  short tokens take no allocation. A command that changes a string in
  place (`APPEND`, `SETRANGE`, `SETBIT`, `PFADD`...) moves it to a `Vec`.
- The slot array of a table grows by half instead of doubling
  (`ab9c772`), so a table is 1/2 to 3/4 full instead of 3/8 to 3/4.

Laptop (Apple M-series), 2M keys `memtier-N`, `used_memory` bytes per key
(how much a change saves depends on where a table's size falls):

| | 32 B values | 8 B values |
|---|---:|---:|
| before (`730ebd9`) | 122 | 98 |
| keys inline | 107 | 83 |
| and values inline | 107 | 75 |
| and slots grow by half | **103** | **71** |
| Redis 8.6 | 94 | 62 |

NameoKV's `used_memory` counts the bytes requested, and Redis's counts
jemalloc's size classes, so the gap is a little wider than the table
shows. The laptop's RSS isn't comparable (NameoKV uses the macOS malloc
there, mimalloc on Linux); the RSS numbers on hizir come with the next
run. Server CPU for the same GET/SET work was unchanged (6 runs each).

### 0.1.2 on hizir: memory and keyspace notifications (2026-12-18)

The two measurements 0.1.2 was released without. `main` at `ac8184f`
(0.1.2 plus `unixsocketgroup` and the Redis 8.4 string commands, nothing
that touches memory or notifications) against the 0.1.1 release, one run
each; raw CSV in `bench/compare/results/2026-12-18-013/` and
`2026-12-18-013-rate/`.

`--workload memory`, bytes per key (10M string keys; 1M of the others):

| | 0.1.1 RSS | 0.1.2 RSS | Redis 8.12 RSS | Valkey 9.2 RSS | 0.1.1 `used_memory` | 0.1.2 `used_memory` |
|---|---:|---:|---:|---:|---:|---:|
| strings, 32 B | 126 | **106** | 107 | 81 | 118 | 101 |
| hashes of 10 x 32 B | 499 | **477** | 510 | 515 | 453 | 437 |
| sets of 10 | 499 | **476** | 448 | 454 | 424 | 408 |
| sets of 10 integers | 154 | **135** | 108 | 111 | 134 | 118 |
| sorted sets of 10 | 501 | **476** | 449 | 454 | 438 | 422 |

Strings are 16% smaller than in 0.1.1 and level with Redis by RSS (the
laptop's 103 against 94 compared `used_memory`, where Redis counts
jemalloc's size classes); Valkey's 81 is still ahead. Every other type
saved 16-25 bytes per key from the slot arrays growing by half.

`--workload notify` (new): GET:SET 10:1, 32 B, 1M keys, 200 connections;
`notify-keyspace-events` off, then `KEA` with one subscriber (`redis-cli
psubscribe`) to expiry events only, which receives nothing here, and to
every event, two per SET. ops/s:

| | P | off | KEA, expired only | KEA, every event (msgs/s received) |
|---|---:|---:|---:|---:|
| NameoKV 0.1.2 | 1 | 1.10M | 1.10M (-0%) | 1.06M (-4%; 190k) |
| Redis 8.12 io8 | 1 | 0.97M | 0.96M (-1%) | 0.93M (-3%; 162k) |
| Valkey 9.2 io8 | 1 | 1.00M | 1.02M (+2%) | 0.99M (-2%; 169k) |
| NameoKV 0.1.2 | 16 | 6.90M | 6.78M (**-2%**) | 5.52M (-20%; 962k) |
| Redis 8.12 io8 | 16 | 3.39M | 3.08M (-9%) | 2.85M (-16%; 493k) |
| Valkey 9.2 io8 | 16 | 3.63M | 3.23M (-11%) | 2.68M (-26%; 465k) |

Turned on with nobody listening for most events, notifications cost
NameoKV 2% pipelined, a quarter of what they cost the others. With a
subscriber to everything, NameoKV still does 1.6x Redis's speed with
notifications off, and delivers twice the messages. The same case at a
fixed 2.5M ops/s (P=16), so every server sends the same stream:

| | p50 ms | p99 ms | server CPU | msgs/s received |
|---|---:|---:|---:|---:|
| NameoKV 0.1.2 | 0.215 | **0.447** | 358% | 423k |
| Redis 8.12 io8 | 0.319 | 0.679 | 266% | 422k |
| Valkey 9.2 io8 | 0.271 | 1.887 | 410% | 417k |

Every subscriber stayed connected. In a `--quick` smoke run (10k keys)
NameoKV went at 8.5M ops/s and dropped the subscriber: `redis-cli` read
about 300k messages/s of the 1.5M sent, and 32 MB queued up within a
second. That is the reference server's default pub/sub hard limit
(`client-output-buffer-limit pubsub 32mb`), which Redis applies the same
way; it just never produced messages that fast here.

### 0.2 on hizir: keys with a TTL (2026-12-19)

The expiry index kept a copy of every key with a TTL in a B-tree; now it
keeps 8 bytes a key and finds the key again through the table (`12b0909`).
`--workload memory`, which now also sets the 10M strings with `EX 86400`,
three runs each (medians; they were within 3 bytes); 0.1.3 release
against `main` at `3aef26e`, raw CSV in `bench/compare/results/2026-12-19/`.
Bytes per key:

| | 0.1.3 RSS | 0.2 RSS | Redis 8.12 RSS | Valkey 9.2 RSS | 0.1.3 `used_memory` | 0.2 `used_memory` |
|---|---:|---:|---:|---:|---:|---:|
| strings, 32 B | 107 | **106** | 106 | 81 | 101 | 101 |
| strings, 32 B, with `EX` | 215 | **128** | 126 | 113 | 192 | 120 |
| hashes of 10 x 32 B | 477 | **476** | 505 | 511 | 437 | 437 |
| sets of 10 | 477 | **476** | 443 | 449 | 408 | 408 |
| sets of 10 integers | 135 | **135** | 102 | 108 | 118 | 118 |
| sorted sets of 10 | 476 | **477** | 443 | 449 | 422 | 422 |

A TTL cost 108 bytes a key; now 22 (Redis 20, Valkey 32), and a key with
a TTL is level with Redis. Nothing else moved. Still ahead of us: Valkey
on strings (its keys and values sit in one allocation) and both on sets,
intsets and sorted sets of 10.

### One hot key: commands queue for the stripe's holder (2026-12-15)

When every connection writes the same key, every command needs the same
stripe. They used to wait on its mutex: asleep, woken one at a time, the
key's data moving to each one's core in turn (2-3 of 8 cores busy).
Holding the lock across a pipeline's commands and spinning on the lock
both made it slower (2026-12-09). Since `730ebd9` a command that finds
its stripe taken (one stripe only; commands on several lock as before)
puts itself in the stripe's queue and waits on a flag of its own; the
thread holding the stripe runs the queue, oldest first, before letting
go (flat combining). The key's data stays on one core, the waiting
threads wake while it keeps working, and a command still sees nothing of
another half done. Uncontended commands pay one load to see the queue is
empty: server CPU for the same GET/SET work over 1M keys was unchanged
(43.0-43.8 s before, 43.1-44.2 s after).

Laptop (M3 Max, the machine busy), 200 connections, `-P 16`, 8 connection
threads, `redis-benchmark` (which tops out near 1.4M ops/s here, so the
set commands hit the client's limit), ops/s:

| one key | NameoKV `1231248` | NameoKV `730ebd9` | Redis 8.6 io8 |
|---|---:|---:|---:|
| SADD | 0.53-0.57M | 1.33-1.41M | 1.41M |
| SISMEMBER | 0.65M | 1.41-1.50M | 1.41-1.50M |
| ZADD | 0.28M | 0.80M | 0.42-0.48M |
| ZRANGEBYSCORE ... LIMIT 0 10 | 0.26M | 0.57-0.61M | 0.40-0.47M |

### Saving an RDB in parallel (2026-12-15)

`SAVE` was one thread too: encode a key, CRC64 its bytes, write through an
8 KB buffer. Since `98ffad7` each of the 1024 stripes of a database is
encoded and checksummed on one of up to 8 threads, the stripes' CRCs are
combined (a CRC is linear: what *n* more bytes do to it is a 64x64 matrix
over GF(2)), and the calling thread writes the pieces in order. Workers
stay a few pieces ahead of the writer, so the memory used is a few
stripes' worth. Loading checksums on 4 threads the same way. The file is
byte for byte what one thread would write; `redis-check-rdb` accepts it.

On the laptop (M3 Max, the 3.0 GB file with 25.3M keys from above, the
machine otherwise busy), fsync included:

| | seconds per `SAVE` |
|---|---|
| NameoKV 0.1.0 | 18 |
| NameoKV `cd98b79` (faster CRC only) | 6.3-8.7 |
| NameoKV `98ffad7` | 0.8-1.5 (5 runs, median 1.1) |
| Redis 8.6 | 19.4-19.7 (16.2-16.5 with `rdbcompression no`) |

Redis compresses values over 20 bytes with LZF by default; NameoKV never
does (the files are the same size here: the values don't compress).
`BGSAVE` and AOF rewrites use the same writer. The hizir numbers come with
the next `startup` run, which now times `SAVE` after each load.

### BGSAVE without stopping clients (2026-12-15)

`BGSAVE` (and every automatic snapshot, and AOF rewrites) used to copy
the whole keyspace under the exclusive lock before writing the copy in
the background: every client waited for the copy. Since `656eb1a` a
snapshot takes a reference to each stripe and marks it; the first write
to a marked stripe copies that stripe (a 1024th of a database) before
changing it, and the snapshot lets go of each stripe once it's written,
so later writes to it copy nothing. The snapshot is still a single point
in time, like a forked Redis child's.

Laptop, the 25.3M keys from above, one client running SETs on random keys
(`bench/compare/grow-probe.py`) while `BGSAVE` runs, slowest request (the
machine busy, load 5-11):

| | slowest request | requests over 5 ms |
|---|---:|---:|
| NameoKV `ed824ee` (copy up front) | 3,947 ms | 6 |
| NameoKV `656eb1a`, 3 runs | 248, 19, 24 ms | 89, 41, 19 |

The requests over 5 ms are writes that copied a stripe (~5 ms each at
25k keys a stripe): up to one per stripe, and none for stripes already
written. In the worst case (every stripe written to before it's saved)
the copies add up to a second copy of the data, as Redis's copy-on-write
pages do after a fork.

### Transactions in parallel (2026-12-12)

`EXEC` used to take the whole keyspace. Since `f581380` a transaction whose
commands all name their keys in their arguments (nearly all of them; not
keyspace-wide commands, scripts, blocking commands or `SELECT`) locks the
stripes of those keys and of its watched keys up front, lowest first, with
the keyspace held shared, runs, and writes its AOF entries as one
`MULTI ... EXEC` batch before letting go. Other transactions and commands
on other keys run at the same time; nothing sees one half done. `WATCH`
no longer takes the keyspace either.

`--workload multi` (MULTI, INCR, INCR, SET, GET, EXPIRE, EXEC on random
keys out of 1M, 200 connections), median of 3 x 20 s; ops/s counts all
seven commands. NameoKV 0.1.0 (`09f0502`) against `f581380`, the others as
in the full run; raw CSV
`bench/compare/results/dev-perf/multi-rivals-f581380.csv`:

| | NameoKV 0.1.0 | NameoKV `f581380` | Valkey io8 | Redis io8 | Dragonfly |
|---|---:|---:|---:|---:|---:|
| ops/s | 1.00M | **1.11M** | 1.03M | 1.02M | 1.02M |
| p99 ms | 0.34 | 0.30 | 0.30 | 0.42 | 0.59 |
| ops/s, `-P 16` | 1.33M | **5.80M** | 2.56M | 2.99M | 3.64M |
| p99 ms | 4.32 | **1.00** | 1.51 | 1.27 | 1.44 |
| server cores used, `-P 16` | 1.7 | 7.7 | 7.9 | 2.5 | 7.9 |

Pipelined, 4.4x the release and 1.6x Dragonfly; unpipelined, level with or
ahead of every server. One of the three pipelined `f581380` runs had a
single 220 ms request (max; p99.9 1.6 ms, the other runs' max 4.7 and
5.7 ms); Valkey io8 had 403 ms and 89 ms ones in this run. `EXEC` now also
shows up in `INFO commandstats` with its time.

### Since the first look (2026-12-08)

The first comparison (one 15 s run per case, NameoKV `38fc9d50`) found
NameoKV behind the multi-threaded servers almost everywhere it was
pipelined: it held one lock around the whole keyspace for a pipelined
batch, so its 8 workers took turns. What changed, in NameoKV ops/s:

| Case | `38fc9d50` (12-08) | `3f54edd` (12-09) |
|---|---:|---:|
| GET/SET, no pipelining | 729k | 1.21M |
| GET/SET, `-P 16` | 0.99M | 7.61M |
| HSET+HGET, no pipelining | 515k | 1.15M |
| HSET+HGET, `-P 16` | 632k | 6.68M |
| MSET 10 keys, `-P 16` | 136k | 819k |
| EVALSHA, `-P 16` | 348k | 2.75M |
| AOF SET, `-P 16` | 752k | 2.81M |
| hashes, RSS bytes/key | 1,615 | 499 |

- Striped keyspace (`915aeeb` to `2d49110`): foldhash instead of SipHash,
  one table lookup per GET/SET, and each database split into stripes
  (64 at first, 1024 now).
  Commands whose keys are all in their arguments hold the keyspace shared
  and lock only their keys' stripes, so connections run side by side.
  Scripts with undeclared keys, MULTI/EXEC, SCAN/KEYS and other
  whole-keyspace commands still take it exclusively.
- Connections served thread per core (`connection-threads`, one event
  loop per CPU, each connection staying on its thread) instead of on a
  Tokio work-stealing pool; stripes on their own cache lines.
- Lua scripts in parallel (`602428c`, `da2fbcd`) and small collections
  packed (`fc42058`, `f62e583`, `2db4366`): the next two sections.

The first look's CSVs are in `bench/compare/results/2026-12-08/`, the quick
runs in between in `2026-12-09-quick/` and `dev-*/`.

### Lua scripts in parallel (2026-12-09)

Until `602428c`, `EVAL`/`EVALSHA` took the keyspace exclusively and all
scripts shared one Lua state, so a script never ran beside anything else.
Now there is one Lua state per core, and a script runs with the keyspace
held shared and only its declared `KEYS`' stripes locked, like any other
command on its keys. `da2fbcd` then trimmed the per-call path (one atomic
load for the `BUSY` check, a four-entry command lookup cache, reused
buffers).

How undeclared keys are handled (scripts may still use them, as in
standalone Redis): a script that reaches past its `KEYS`, calls a
keyspace-wide command (`SELECT`, `KEYS`, `SCAN`, `DBSIZE`, `FLUSHALL`,
`PUBLISH`, ...) or writes to a value too big to save cheaply (over 128
elements or 64 KB) moves to the exclusive path, and that script stays
there from then on. If it hasn't written yet, it simply starts over. If it
has, a key in a stripe above all the ones it holds is locked in order
(that can't deadlock); a lower stripe is only tried, and if it is busy the
writes made so far are undone from the old values saved before each write,
then the script starts over exclusively. Waiting for a lower stripe could
deadlock with a command that holds it and waits for one of ours, which is
why it is never waited for. Writes reach the AOF as one `MULTI`/`EXEC`
when the script ends, so an undone run leaves nothing in the log either.

`EVALSHA` doing INCR+EXPIRE on one key (the rate limiter case), quick run
(one 10 s run per case, 10k-100k keys), same machine (ops/s); the full run's
numbers are in the data types table above. Raw CSVs in
`bench/compare/results/dev-lua/`:

| | NameoKV `2d49110` | `602428c` | `da2fbcd` | Valkey io8 | Dragonfly |
|---|---:|---:|---:|---:|---:|
| no pipelining | 334k | 769k | **809k** | 673k | 869k |
| `-P 16` | 371k | 2.58M | **2.85M** | 896k | 2.62M |

Server CPU with `-P 16` went from ~1.4 to ~6.3 of the 8 cores. The other
cases of the `types` workload didn't change (within noise).

### Small collections packed (2026-12-09)

Hashes first (`fc42058`), then sets (`f62e583`) and sorted sets
(`2db4366`) are stored compactly while small, as the reference server
does; the details are below. Full memory run on hizir (3 runs, all four
servers measured the same day; NameoKV `2db4366`), 1M keys each, RSS
bytes per key (`used_memory` in brackets). Raw CSV:
`bench/compare/results/dev-hash/memory-2db4366.csv`:

| 1M keys of | Redis | Valkey | Dragonfly | NameoKV before | NameoKV now |
|---|---:|---:|---:|---:|---:|
| hashes, 10 x 32 B fields | 505 (501) | 511 (504) | 523-529 (513) | 1,615 | **525-536** (455) |
| sets, 10 x 32 B members | 443 (437) | 449 (440) | 647-652 (641) | ~1,450 * | **520-525** (425) |
| sets, 10 integers | 102 (101) | 108 (104) | 116-118 (113) | ~1,030 * | **194-198** (137) |
| sorted sets, 10 x 32 B members | 443 (437) | 449 (440) | 452-460 (449) | ~1,900 * | **527-532** (440) |

\* measured on the laptop before the change (the workload had no set
cases then); Redis 8.6 on the laptop was within 10 bytes of hizir's
numbers.

What's left is per key, not per element: by `used_memory` NameoKV is now
level with or below Redis for every case but integer sets, and RSS
carries ~80-90 bytes per key more (allocator pages; strings show the
same gap). The integer sets' extra ~35 bytes of `used_memory` are the
same per-key overhead on a value that is otherwise only ~50 bytes.

- **Sets** start as an intset (sorted integers, 2, 4 or 8 bytes wide,
  found by binary search; `SMEMBERS` comes back sorted, as upstream) or a
  packed buffer of strings. Limits: `set-max-intset-entries` (512),
  `set-max-listpack-entries` (128), `set-max-listpack-value` (64). A
  non-integer turns an intset into packed strings while that fits.
  `SINTERSTORE` and friends store small results compactly. RDB/`DUMP`:
  types 11 (intset) and 20 (set listpack).
- **Sorted sets** are packed in (score, member) order up to
  `zset-max-listpack-entries` (128) members of at most
  `zset-max-listpack-value` (64) bytes, whole-number scores as varints;
  past that, the B+tree as before. RDB/`DUMP`: type 17 (zset listpack).
- Redis 8.6 loads all of these from our RDB files and `DUMP` payloads,
  and we load its (checked locally, both directions).

Speed: the quick `types` run after `2db4366` matched the one before
within noise (the set and sorted-set cases use one big key, which stays
a table or tree; raw CSV `dev-hash/types-2db4366.csv`).

#### Hashes in detail

Since `fc42058` a hash starts packed: one buffer holding a count and the
fields and values with varint lengths, found by comparing fields in order,
as the others' listpack. It becomes a table once it passes
`hash-max-listpack-entries` (512) or a field or value passes
`hash-max-listpack-value` (64 bytes), and never goes back. Both limits work
as in the reference server (config file, `CONFIG SET`, the `ziplist`
names), `OBJECT ENCODING` reports `listpack` or `hashtable`, and RDB/`DUMP`
write packed hashes as listpacks, which Redis 8 loads. A packed hash is a
single allocation: the hash is held in the key's value directly (16 bytes),
without the box it had.

1M hashes of 10 x 32 B fields, full run (3 runs), RSS bytes per key; the
others are from the 2026-12-08 first look. Raw CSVs in
`bench/compare/results/dev-hash/`:

| | NameoKV `2d49110` | NameoKV `fc42058` | Redis | Valkey | Dragonfly |
|---|---:|---:|---:|---:|---:|
| RSS bytes/key | 1,615 | **530-544** | 505 | 511 | 530 |
| `used_memory` bytes/key | | 456 | | | |

Speed, quick run (one 10 s run, 10k keys), same machine (ops/s):

| HSET+HGET | NameoKV `2d49110` | NameoKV `fc42058` | Valkey io8 | Dragonfly |
|---|---:|---:|---:|---:|
| no pipelining | 936k | 960k | 1.03M | 1.10M |
| `-P 16` | 6.26M | **6.98M** | 3.31M | 5.48M |

Linear search has a price on big packed hashes, as in the reference server:
on a laptop, `HGET` of the last field of a 500-field packed hash (one key,
50 connections, `-P 16`) ran at 264k ops/s, against 237k for Redis 8.6 on
the same hash and 928k for NameoKV with the hash as a table. Keys spread
over stripes are unaffected; lower `hash-max-listpack-entries` for big hot
hashes. Other cases of the `types` workload didn't change (within noise).

### What it means for NameoKV

- GET/SET, lists, hashes, MSET, Lua and AOF writes: NameoKV is the fastest
  of the four in the full run. Pipelined: 1.2-2x Dragonfly and 1.5-3.6x
  Valkey with 8 I/O threads. Unpipelined, where the client's round trips
  set the pace: level to 22% ahead. Its p99 is the lowest or level.
- One hot key written by every connection: behind when pipelined (40% of
  Valkey io8 on a single set, half of Redis io8 on a single sorted set).
  Unpipelined, the single set is ahead and the single sorted set at 62% of
  Redis io8.
- MULTI/EXEC: in this run (0.1.0) 90% of Valkey io8 unpipelined and below
  single-threaded Redis pipelined, because a transaction took the whole
  keyspace. Since `f581380` the fastest of the four in both (1.11M and
  5.80M; "Transactions in parallel" above).
- Memory: small hashes, sets and sorted sets are about as compact as the
  others since `2db4366`; strings cost ~20% more per key than Redis and
  integer sets ~50% more.
- Startup: in this run (0.1.0) loading a 20M-key RDB took about as long
  as in Valkey, 20% longer than Redis. Since `0c900f4` it is the fastest
  of the four: 1.45 s against 6.6-9.1 ("Loading an RDB in parallel").

## Laptop measurements (M3 Max)

### Setup

- Apple M3 Max (14 cores), macOS, 2026-12-08. NameoKV 0.1.0, release build; the reference server 8.6.2 from Homebrew.
- Each server alone, persistence off (`--save ""`, no AOF), default settings
  otherwise (the reference server with its default single I/O thread).
- `redis-benchmark` on the same machine: 50 connections, 4 client threads
  (one client thread is the bottleneck otherwise), random keys out of 1M.
- Client and server share the CPU, so absolute numbers are lower than on two
  machines; the comparison is what matters.

### Throughput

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

### Latency while the keyspace grows

One client sets 4M new keys back to back, so the keyspace table doubles
several times underneath it. NameoKV resizes incrementally (a few slots per
write), so no single write pays for a whole resize:

| | p50 ms | p99 ms | max ms (4 runs) |
|---|---:|---:|---:|
| NameoKV | 0.039 | 0.055–0.063 | 2.5–6.4 |
| Reference | 0.039 | 0.047–0.055 | 3.5–10.6 |

The maxima change from run to run: on a busy laptop they're mostly
scheduler noise. On a quieter run earlier in development, NameoKV's maximum
was 0.25 ms against the reference server's 1.1 ms, but that didn't
reproduce. On the benchmark machine a client timing every request
(2026-12-13, see "Latency while the keyspace grows" above) found 18 requests
over 0.5 ms in 4M for NameoKV against 333 for Redis.

### Memory per key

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
