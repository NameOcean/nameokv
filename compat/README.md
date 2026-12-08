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
| `ioredis` | ioredis 6 | `cd compat/node && npm ci` |
| `node-redis` | node-redis 6 (pinned to RESP2) | same |
| `bullmq` | BullMQ 6 | same |
| `go-redis` | go-redis v9 | Go 1.23+ |
| `jedis` | Jedis 8 | JDK 17, Maven |
| `sidekiq` | Sidekiq 8, embedded | Ruby 3.2+, `cd compat/ruby && bundle install` |

Known gaps (2026-12-08):

- **RESP3.** redis-py 8 and go-redis v9 try `HELLO 3` and fall back to
  RESP2 (redis-py logs a warning per connection). node-redis 6 doesn't fall
  back, so its suite sets `RESP: 2`. Sidekiq 7+ requires RESP3 and fails.
- **Streams.** BullMQ's scripts use `XADD`, `XREAD`, `XRANGE` and `XTRIM`,
  so it fails until streams exist.

CI runs every suite on each push (`.github/workflows/ci.yml`); the two
blocked ones are allowed to fail.

## Fuzzing and soak

`fuzz/` has cargo-fuzz targets for the RESP parser, the RDB loader (and
`RESTORE` payloads) and the AOF loader, seeded from real files in
`fuzz/seeds/`:

```bash
cargo +nightly fuzz run rdb fuzz/corpus/rdb fuzz/seeds/rdb -- -max_total_time=600
```

`scripts/soak.py --hours 24` runs a mixed workload with AOF rewrites and
snapshots and fails if memory keeps growing after warm-up.
