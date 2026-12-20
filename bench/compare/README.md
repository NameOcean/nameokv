# Comparative benchmark: NameoKV, Redis, Valkey, Dragonfly

Same machine, same cores, same load generator, one server at a time. The plan
behind it is in [TODO.md](../../TODO.md) ("Next: comparative benchmark").

## Machine

hizir (AMD Ryzen AI Max+ 395, 16 cores / 32 threads in two CCDs, 30 GB RAM,
Ubuntu 26.04, kernel 7.1). The server is pinned to CPUs `0-7` (eight cores of
CCD 0, SMT siblings left idle), memtier to `8-15,24-31` (all of CCD 1).
Client and server share the machine, but not caches or cores.

hizir is a home server that also runs LLM agents, browser desktops and an
Intel macOS VM. `run.sh` refuses to start while a VM runs or the load average
is 4 or more (`--allow-busy` overrides, for smoke tests only); stop the VM
first (KB `runbooks/macos-vm-hizir.md`).

## Install and run (from the laptop)

```bash
gh workflow run release.yml          # only if no release build matches HEAD's server code
fab bench-setup                      # /opt/kvbench on hizir; idempotent
fab bench-run --workload getset      # one workload, in the background
fab bench-status
fab bench-fetch                      # CSVs and logs into bench/compare/results/
python3 bench/compare/render.py bench/compare/results/<date>/*.csv
fab bench-uninstall
```

`fab bench-run --workload getset --quick --allow-busy` is a 5-second smoke
test per case.

## What gets installed

`versions.env` pins every version and checksum. `setup.sh` builds Redis and
Valkey from their release tarballs (plain `make`: jemalloc, no TLS, no
modules), unpacks Dragonfly's release binary, installs the NameoKV static
musl build from a release workflow run, and pulls memtier_benchmark's Docker
image by digest (run with `--network host`). Everything lives in
`/opt/kvbench/<name>-<version>`; `manifest.txt` there records versions,
hashes and machine facts.

## Server settings

All: port 6499, bound to `127.0.0.1`, no password, persistence off, no
`maxmemory`, fresh process per workload (per key space in `getset`).

| Variant | Threads |
|---|---|
| `redis`, `valkey` | default single I/O thread (what most people run) |
| `redis-io8`, `valkey-io8` | `io-threads 8` |
| `dragonfly` | `--proactor_threads=8` |
| `nameokv` | Tokio workers = CPUs in the affinity mask = 8 |
| `sabledb` (opt-in, not in the default list) | `workers = 8`; RocksDB on `/dev/shm`, WAL off (its fastest setting; built from source, `versions.env`) |

During a run the CPU governor is `performance` (restored afterwards); THP is
`madvise`.

## Workloads (`run.sh <workload>`)

| Workload | What |
|---|---|
| `getset` | GET:SET 10:1 and 1:1, 32 B and 1 KB values, 1M and 10M keys (1 KB only with 1M), pipeline 1 and 16, 50 / 200 / 1000 connections. Prefilled key space, random keys |
| `rate` | each server's own unpipelined peak (10:1, 200 connections), then fixed-rate runs at 50% and 80% of it: the fair latency comparison |
| `types` | LPUSH+RPOP on 1000 lists, HSET+HGET, ZADD+ZRANGEBYSCORE and SADD+SISMEMBER on one 1M-member key each, MSET of 10 keys, EVALSHA rate limiter (INCR+EXPIRE); pipeline 1 and 16 |
| `multi` | MULTI + 5 commands + EXEC; `.meta` records EXEC counts as a check |
| `memory` | 10M strings of 32 B (without and with `EX`), 1M hashes of 10×32 B fields, 1M sets of 10×32 B members, 1M sets of 10 integers, 1M sorted sets of 10×32 B members: RSS and `used_memory` per key |
| `aof` | SET with AOF `everysec` (Dragonfly has no AOF: n/a) |
| `startup` | load a 20M-key RDB (written by NameoKV as RDB 11: Redis 8.12 writes RDB 17, which Valkey 9.2 and NameoKV cannot read), time to first PONG; then SAVE it back, timed |
| `notify` | keyspace notifications: GET:SET 10:1, 32 B, 1M keys, 200 connections, P=1 and 16, with `notify-keyspace-events` off, then `KEA` with one subscriber to `__keyevent@*__:expired` (receives nothing) and one to `__key*__:*` (every event); reports whether the subscriber was still connected and the messages it received per second. Dragonfly: n/a (only `Ex`) |

Each timed case runs a 10 s warm-up, then 3 runs of 60 s; the tables show the
median and half the range. Each row records server CPU (percent of one core)
and client CPU (percent of the client cores); above 80% the client may be the
limit and `render.py` says so.

Not covered yet: Pub/Sub fan-out (memtier has no subscriber mode).

Full `getset` is 36 cases × 6 variants × 3.7 minutes, about 13 hours; trim
with `SIZES`, `KEYSPACES`, `RATIOS`, `PIPELINES`, `CONNS` in the environment.
