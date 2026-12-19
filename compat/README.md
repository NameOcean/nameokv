# Client compatibility suites

Real client libraries and job queues run against a release build of
NameoKV. Each suite drives the library through its own API (connection
pools, pipelines, transactions with `WATCH`, Lua, pub/sub, blocking pops,
scan iterators), so a protocol or reply-shape difference shows up as the
library misbehaving, as it would in an application.

```bash
compat/run.sh redis-py           # one suite
compat/run.sh ioredis go-redis   # several
compat/run.sh all
```

`run.sh` builds `target/release/nameokv-server` if it is missing (or uses
`NAMEOKV_BIN`), starts it on a free data directory at `NAMEOKV_PORT`
(default 6390), runs the suites and stops it. Each language's dependencies
must be installed first:

| Suite | Library | Setup |
|---|---|---|
| `redis-py` | redis-py 8 | `pip install -r compat/python/requirements.txt` |
| `celery` | Celery 5.7, worker process, broker and result backend | same |
| `rq` | RQ 2.1: burst worker, results (streams), failures, dependencies, scheduled jobs | same |
| `pyredisrpc` | pyredisrpc 0.4: RPC over lists (`BLPOP` both ways), several server processes, errors, timeouts, calls piled up | same |
| `ioredis` | ioredis 6 | `cd compat/node && npm ci` |
| `node-redis` | node-redis 6 (RESP3, plus a RESP2 client) | same |
| `bullmq` | BullMQ 6 | same |
| `go-redis` | go-redis v9 | Go 1.23+ |
| `jedis` | Jedis 8 | JDK 17, Maven |
| `sidekiq` | Sidekiq 8, embedded | Ruby 3.2+, `cd compat/ruby && bundle install` |

redis-py 8 stops waiting for a reply after 5 seconds by default, a `BLPOP`
that waits longer included, on any server. Programs built on such waits
(pyredisrpc) need `?socket_timeout=` in their URL.

No known gaps (2026-12-09): BullMQ's scripts use `XADD`, `XREAD`, `XRANGE`
and `XTRIM` and no consumer groups, so it passes since streams landed.

CI runs every suite on each push (`.github/workflows/ci.yml`) and every
one must pass.

Stream replies (consumer groups included), the EXPIRE options, the
Redis 8.4 string commands, hash field TTLs, `SORT` and the GEO commands
are also compared byte for byte with the reference server, in RESP2 and RESP3:

    LC_ALL=C redis-server --port 6379 --save "" &
    target/release/nameokv-server --port 6390 --save "" &
    python scripts/diff_replies.py 6379 6390 compat/diff/streams.txt compat/diff/groups.txt compat/diff/expire.txt compat/diff/strings.txt compat/diff/hashttl.txt compat/diff/sort.txt compat/diff/geo.txt

Keyspace notifications are compared the same way: the events each command
publishes, and their order.

    python scripts/diff_events.py 6379 6390 compat/diff/events.txt

## Fuzzing and soak

`fuzz/` has cargo-fuzz targets for the RESP parser, the RDB loader (and
`RESTORE` payloads) and the AOF loader, seeded from real files in
`fuzz/seeds/`:

```bash
cargo +nightly fuzz run rdb fuzz/corpus/rdb fuzz/seeds/rdb -- -max_total_time=600
```

`scripts/soak.py --hours 24` runs a mixed workload with AOF rewrites and
snapshots and fails if memory keeps growing after warm-up. Next to it
`scripts/soak_rq.py` runs real RQ workers (forking ones and `SimpleWorker`):
up to 20,000 jobs pile up while the workers are suspended or stopped, then
they are drained, again and again. The jobs include failures, retries,
dependencies, scheduled and cancelled ones; each must run exactly once, and
a full queue left at the end must survive the restarts from the AOF and the
RDB and then run. `scripts/soak_rpc.py` adds RPC over lists (pyredisrpc):
its servers are killed and replaced while calls pile up, and every call must
run once and get its own answer. Needs `pip install -r compat/python/requirements.txt`.
