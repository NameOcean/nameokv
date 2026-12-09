# Benchmarks

NameoKV against the reference server 8.6, on the same machine, measured with
`redis-benchmark`. These are the numbers of one laptop on one day; run
[scripts/bench.sh](../scripts/bench.sh) on your own hardware before relying
on them:

```bash
scripts/bench.sh nameokv=target/release/nameokv-server reference=$(which redis-server)
```

## Comparison with Redis, Valkey and Dragonfly (first look, 2026-12-08)

A short run on our benchmark machine, made with
[bench/compare/](../bench/compare/README.md) (scripts, settings and every
command line are there; raw CSVs in `bench/compare/results/`). It is a
first look: one 15-second run per case (the `rate` rows are 3 runs of 60 s),
and the machine also ran other services. The full run (3 runs of 60 s, the
whole matrix) is still to do. Treat differences under ~10% as noise.

**Machine.** hizir: AMD Ryzen AI Max+ 395 (16 cores, 32 threads, two CCDs),
30 GB, Ubuntu 26.04, kernel 7.1, governor `performance`, THP `madvise`. The
server is pinned to 8 cores of one CCD (`taskset -c 0-7`), memtier_benchmark
2.6.2 to the other CCD. Client CPU stayed under 60% in every case.

**Servers.** Redis 8.12.2 and Valkey 9.2.1 built from source (jemalloc),
each with the default single I/O thread and with `io-threads 8`; Dragonfly
v2.1 with `--proactor_threads=8`; NameoKV 0.1.0 (`38fc9d50`, static musl
build, 8 Tokio workers). Persistence off unless stated, no `maxmemory`,
fresh process per workload.

### GET/SET (10:1, 32 B values, 1M keys, 200 connections)

| | Redis | Redis io8 | Valkey | Valkey io8 | Dragonfly | NameoKV |
|---|---:|---:|---:|---:|---:|---:|
| ops/s, no pipelining | 163k | 1.02M | 163k | 1.06M | 1.07M | 729k |
| p99 ms | 1.39 | 0.38 | 1.55 | 0.27 | 0.33 | 0.56 |
| ops/s, `-P 16` | 1.41M | 3.61M | 1.63M | 3.59M | 5.34M | 0.99M |
| p99 ms | 4.42 | 1.05 | 3.84 | 1.38 | 1.04 | 6.78 |
| server CPU, `-P 16` (cores) | 0.9 | 3.2 | 0.9 | 3.5 | 7.9 | 1.3 |

Without pipelining NameoKV reaches about 70% of the multi-threaded servers
and is 4.5x the single-threaded ones. With pipelining it falls behind even
single-threaded Redis: it holds the one keyspace lock for a whole pipelined
batch, so its 8 workers take turns and it uses 1.3 cores. Every pipelined
case below shows the same 1-1.5 cores.

### Latency at a fixed rate (GET/SET 10:1, no pipelining, 200 connections)

Each server at 50% and 80% of its own peak (3 runs of 60 s, median):

| | Redis | Redis io8 | Valkey | Valkey io8 | Dragonfly | NameoKV |
|---|---:|---:|---:|---:|---:|---:|
| peak ops/s | 161k | 1.02M | 167k | 1.06M | 1.08M | 727k |
| p99 ms at 50% | 0.20 | 0.25 | 0.21 | 0.26 | 0.24 | 0.34 |
| p99 ms at 80% | 0.21 | 0.29 | 0.22 | 0.30 | 0.29 | 0.57 |

### Data types (ops/s, 200 connections)

| Case | Redis | Redis io8 | Valkey | Valkey io8 | Dragonfly | NameoKV |
|---|---:|---:|---:|---:|---:|---:|
| LPUSH+RPOP, 1000 lists | 171k | 1.06M | 170k | 1.02M | 1.08M | 912k |
| HSET+HGET | 164k | 1.05M | 165k | 1.02M | 1.03M | 515k |
| ZADD+ZRANGEBYSCORE, one 1M-member key | 152k | 745k | 138k | 467k | 508k | 400k |
| SADD+SISMEMBER, one key | 166k | 1.03M | 165k | 1.04M | 858k | 855k |
| MSET 10 keys | 128k | 437k | 127k | 374k | 449k | 129k |
| EVALSHA (INCR+EXPIRE) | 143k | 773k | 139k | 637k | 839k | 254k |
| MULTI + 5 commands + EXEC | 166k | 1.02M | 168k | 1.02M | 1.02M | 828k |
| *with `-P 16`:* | | | | | | |
| LPUSH+RPOP | 1.45M | 3.49M | 1.41M | 2.55M | 5.13M | 1.47M |
| HSET+HGET | 1.35M | 3.34M | 1.24M | 2.16M | 4.53M | 632k |
| ZADD+ZRANGEBYSCORE, one key | 678k | 1.04M | 457k | 540k | 533k | 518k |
| SADD+SISMEMBER, one key | 1.10M | 3.09M | 1.22M | 3.26M | 1.71M | 1.24M |
| MSET 10 keys | 395k | 509k | 337k | 400k | 665k | 136k |
| EVALSHA (INCR+EXPIRE) | 708k | 1.00M | 642k | 790k | 2.32M | 348k |
| MULTI + 5 commands + EXEC | 1.38M | 3.02M | 1.41M | 2.50M | 3.59M | 1.02M |

Ops/s counts commands (a MULTI/EXEC transaction is 7). NameoKV's weak spots
even without pipelining: `MSET` (1.8 cores used), Lua (2.7 cores) and
`HSET`/`HGET` (half the others).

### With AOF (`appendfsync everysec`, SET, 32 B, 200 connections)

| | Redis | Redis io8 | Valkey | Valkey io8 | Dragonfly | NameoKV |
|---|---:|---:|---:|---:|---:|---:|
| ops/s | 156k | 811k | 155k | 882k | n/a (no AOF) | 544k |
| ops/s, `-P 16` | 966k | 1.34M | 1.17M | 2.01M | n/a | 752k |

### Memory per key and startup

| | Redis | Valkey | Dragonfly | NameoKV |
|---|---:|---:|---:|---:|
| 10M strings, 32 B values: RSS bytes/key | 106 | 81 | 86 | 126 |
| 1M hashes of 10×32 B fields: RSS bytes/key | 505 | 511 | 530 | 1,615 |
| load a 2.4 GB RDB (20M keys), seconds | 7.3 | 8.7 | 6.4 | 9.4 |

The RDB was written by NameoKV (RDB 11): Redis 8.12 writes RDB 17, which
neither Valkey 9.2 nor NameoKV loads. Small hashes cost NameoKV three times
as much: the others pack them into one listpack, NameoKV gave every field
its own table entry. Fixed since `fc42058`: 530-544 bytes/key, see "Small
hashes packed" below.

### After the striped keyspace (2026-12-09)

The numbers above are NameoKV `38fc9d50`, with one lock around the whole
keyspace. Since then (commits `915aeeb` to `2d49110`): foldhash instead of
SipHash, one table lookup per GET/SET, and a striped keyspace: each
database is 64 stripes, and commands whose keys are all in their
arguments hold the keyspace shared and lock only their keys' stripes, so
connections run side by side. Scripts, MULTI/EXEC, SCAN/KEYS and other
whole-keyspace commands still take it exclusively.

Quick run (`run.sh --quick`: one 10-second run per case, 10k-100k keys),
same machine and settings; `nameokv` is `38fc9d50`, `nameokv-dev` the new
build (`2d49110`). Raw CSVs in `bench/compare/results/2026-12-09-quick/`.

GET/SET 10:1, 32 B values, 100k keys, 200 connections (ops/s):

| | NameoKV before | NameoKV now | Valkey io8 | Dragonfly |
|---|---:|---:|---:|---:|
| no pipelining | 849k | 944k | 1.04M | 1.10M |
| `-P 16` | 1.39M | **7.37M** | 3.50M | 5.82M |
| `-P 16`, 1 KB values, 10k keys | 1.75M | **6.74M** | 4.06M | 4.52M |

Data types, 200 connections (ops/s):

| Case | NameoKV before | NameoKV now | Valkey io8 | Dragonfly |
|---|---:|---:|---:|---:|
| LPUSH+RPOP | 950k | 947k | 1.04M | 1.08M |
| HSET+HGET | 895k | 936k | 1.03M | 1.10M |
| ZADD+ZRANGEBYSCORE, one key | 671k | 830k | 775k | 791k |
| SADD+SISMEMBER, one key | 948k | 961k | 1.02M | 840k |
| MSET 10 keys | 369k | **621k** | 488k | 553k |
| EVALSHA (INCR+EXPIRE) | 323k | 334k | 673k | 869k |
| MULTI + 5 commands + EXEC | 975k | 941k | 1.03M | 987k |
| *with `-P 16`:* | | | | |
| LPUSH+RPOP | 1.45M | **6.39M** | 2.59M | 5.28M |
| HSET+HGET | 1.46M | **6.26M** | 3.31M | 5.48M |
| ZADD+ZRANGEBYSCORE, one key | 895k | **1.20M** | 897k | 1.12M |
| SADD+SISMEMBER, one key | 2.01M | 3.87M | 3.89M | 2.54M |
| MSET 10 keys | 396k | 630k | 619k | 879k |
| EVALSHA (INCR+EXPIRE) | 430k | 371k | 896k | 2.62M |
| MULTI + 5 commands + EXEC | 1.70M | 2.60M | 3.06M | 2.38M |

Single runs: treat differences under ~10% as noise. The full run (3 x 60 s)
is still to do and will replace both tables.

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

`EVALSHA` doing INCR+EXPIRE on one key (the rate limiter case), quick run,
same machine and settings as above (ops/s). Raw CSVs in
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
others are from the 2026-12-08 comparison above. Raw CSVs in
`bench/compare/results/dev-hash/`:

| | NameoKV `2d49110` | NameoKV `fc42058` | Redis | Valkey | Dragonfly |
|---|---:|---:|---:|---:|---:|
| RSS bytes/key | 1,615 | **530-544** | 505 | 511 | 530 |
| `used_memory` bytes/key | | 456 | | | |

Speed, quick run, same settings as the tables above (ops/s):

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

- Pipelined traffic: NameoKV is now the fastest of the four for GET/SET,
  lists, hashes and sorted sets (1.1-2x Valkey with 8 I/O threads, ahead of
  Dragonfly), level with Valkey on sets.
- Unpipelined traffic: 90-95% of Valkey io8 and Dragonfly for most
  commands (the client's round trips set the pace there), ahead on MSET and
  the single-key sorted set.
- Lua scripts: no longer weak since `602428c` (see above): EVALSHA is
  ahead of Valkey io8 unpipelined and level with Dragonfly pipelined.
- Small hashes, sets and sorted sets: about as compact as the others since
  `2db4366` (see above); integer sets still ~2x Redis per key.
- Still weak: MULTI/EXEC pipelined (85% of Valkey).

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

The maxima are similar for both servers and change from run to run: on a
busy laptop they're scheduler noise rather than resize pauses. On a quieter
run earlier in development, NameoKV's maximum was 0.25 ms against the
reference server's 1.1 ms.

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
