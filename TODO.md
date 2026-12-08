# NameoKV — road to MVP

**MVP goal:** a single-node server that can replace the reference server for
the everyday workloads people run on it — caches, session stores, job queues
(Sidekiq, BullMQ, Celery, RQ), distributed locks and rate limiters — with
existing client libraries and no code changes.

Items are in implementation order. Each one ships with unit tests, a TCP
test, persistence round-trips where relevant, and an interop check against
the reference server.

## Done

- [x] RESP2 and RESP3 protocols, pipelining, inline commands
- [x] Strings, hashes, lists, sets, sorted sets, TTLs
- [x] Pub/Sub (channels and patterns, slow-subscriber limit)
- [x] RDB snapshots (reads v1–13, writes v11)
- [x] AOF persistence (multi-part layout, group commit, rewrite)

## MVP

1. [x] **Multiple databases**: `SELECT 0..15`, `MOVE`, `SWAPDB`, `FLUSHDB`
   versus `FLUSHALL`, `--databases`. Every database is saved to and loaded
   from RDB and AOF (`SELECT` in the log). `INFO keyspace` lists each one.
   Celery, Django and Sidekiq setups often use database numbers.
2. [x] **Transactions**: `MULTI` / `EXEC` / `DISCARD` / `WATCH` / `UNWATCH`.
   Queued commands run atomically. `EXEC` aborts after a queuing error or
   when a watched key changed. Transactions are logged to the AOF as
   `MULTI … EXEC`. Every lock and queue library relies on these.
3. [x] **Iteration**: `SCAN` (`MATCH` / `COUNT` / `TYPE`), `HSCAN`, `SSCAN`,
   `ZSCAN`, `RANDOMKEY`, `TOUCH`, `OBJECT ENCODING|IDLETIME|REFCOUNT|FREQ`.
   A cursor must return every key that exists for the whole scan, even
   while the keyspace changes.
4. [x] **Blocking commands**: `BLPOP`, `BRPOP`, `BLMOVE`, `BRPOPLPUSH`,
   `BLMPOP`, `BZPOPMIN`, `BZPOPMAX` (plus `BZMPOP`, `LMPOP`, `ZMPOP`). Waiting clients are served first come,
   first served, and the AOF logs the non-blocking command that actually ran.
   Timeouts, disconnects and `MULTI` are handled. Job queues depend on these.
5. [x] **Authentication and safety**: `requirepass`, `AUTH [user] pass`,
   `HELLO … AUTH`, and protected mode (refuse remote clients when no
   password is set). Also `maxclients` and the idle client `timeout`.
6. [x] **Memory limits**: `maxmemory` with the eviction policies
   `noeviction`, `allkeys-lru`, `volatile-lru`, `allkeys-lfu`,
   `volatile-lfu`, `allkeys-random`, `volatile-random`, `volatile-ttl`.
   Memory usage is tracked approximately. `OOM` errors are returned under
   `noeviction`. `INFO memory` and `MEMORY USAGE` report it. Required for
   the cache use case.
7. [x] **Lua scripting**: `EVAL`, `EVALSHA`, `EVAL_RO`, `SCRIPT
   LOAD|EXISTS|FLUSH|KILL`, `redis.call`/`pcall`, `redis.sha1hex`, `cjson`
   and the error replies. Scripts run atomically and are logged to the AOF
   as their effects. Redlock, rate limiters, BullMQ and Sidekiq need it.
   (Also `cmsgpack`, `bit`, `struct`, shebang flags, `BUSY`. Not done:
   `FUNCTION`/`FCALL`, `SCRIPT DEBUG`, `redis.setresp(3)`.)
8. [x] **Client and introspection commands**: `CLIENT SETNAME|GETNAME|LIST|
   KILL|INFO|SETINFO|NO-EVICT|NO-TOUCH|PAUSE|UNPAUSE|UNBLOCK`, `COMMAND
   COUNT|INFO|DOCS|LIST|GETKEYS|GETKEYSANDFLAGS`, `TIME`, `INFO` sections
   (server, clients, memory, persistence, stats, replication stub, cpu,
   errorstats, keyspace, commandstats), `SLOWLOG`, `CONFIG SET|RESETSTAT`
   for runtime-safe settings. (Not done: `COMMAND` key specs and doc text,
   per-key flags in `GETKEYSANDFLAGS`.) Per-command statistics cost ~7-9%
   of pipelined throughput with 50 clients; holding the keyspace lock
   across a pipelined batch (done 2026-12-08) more than won it back.
9. [x] **Remaining common commands**:
   - Sorted sets: `ZRANGEBYLEX`, `ZREVRANGEBYLEX`, `ZLEXCOUNT`,
     `ZREMRANGEBYLEX`, `ZUNIONSTORE`, `ZINTERSTORE`, `ZDIFFSTORE`, `ZUNION`,
     `ZINTER`, `ZDIFF`, `ZRANGESTORE`, `ZRANDMEMBER`, `ZINTERCARD`, and
     `BYLEX` in `ZRANGE`
   - Hashes, lists and sets: `HRANDFIELD`, `HGETDEL`, `HGETEX`, `SINTERCARD`
   - Bitmaps: `SETBIT`, `GETBIT`, `BITCOUNT`, `BITPOS`, `BITOP` (including
     `DIFF`, `DIFF1`, `ANDOR`, `ONE`), `BITFIELD`, `BITFIELD_RO`
   - HyperLogLog: `PFADD`, `PFCOUNT`, `PFMERGE`, in the reference format
     (byte-identical values, so they move between servers)
   - Keys: `DUMP`, `RESTORE` (payloads from other servers load; ours are
     RDB 11), `OBJECT`, `WAIT` and `WAITAOF`
   Checked reply-by-reply against the reference server (2026-12-08). Not
   done: hash field TTLs (`HGETEX` with a future expiry is refused, as
   `HSETEX` already was), `PFDEBUG`/`PFSELFTEST`.
10. [x] **Configuration file**: read a `nameokv.conf` with the reference
    server's directive syntax (a documented subset), so existing config
    files work. Command-line flags override it.
    Done: `nameokv-server [file|-] [--directive value ...]`, quoting and
    `include` (with globs), multiple `bind` addresses, `pidfile`,
    `logfile`, `hz` and slow log settings, `CONFIG REWRITE` and
    `INFO config_file`. The reference server's stock config file starts unchanged
    (2026-12-08); its tuning directives are accepted and ignored, and the
    ones we can't honour (`rename-command`, ACL users, unix sockets, TLS,
    replication, keyspace notifications, `daemonize yes`) stop startup.
11. [x] **Data-structure performance**: O(log n) rank and index lookups,
    cursor indexes for scans, incremental rehashing, a compact keyspace.
    Done 2026-12-08 (numbers measured that day on an M-series Mac,
    pipelined `redis-benchmark`):
    - The keyspace lock is held across a pipelined batch, up to 128
      commands, instead of taken per command.
    - Sorted sets are a B+tree with subtree counts, so `ZRANK`, `ZRANGE` by
      index or with `LIMIT`, `ZCOUNT`, `ZLEXCOUNT` and the reverse ranges
      are O(log n): on 1M members 60-1000x faster than before, on par with
      the reference server; `ZADD`/`ZINCRBY` faster than it.
    - The keyspace, hashes, sets and the zset member index share one
      hash-ordered open-addressing table (`table.rs`): scans cost O(COUNT)
      (`HSCAN` on 1M fields 24 -> 102k req/s, reference 39k; `SSCAN` 33 ->
      171k, reference 73k), `SPOP`/`SRANDMEMBER` are O(1).
    - Resizes migrate 16 slots per write, so growing to 4M keys has a
      worst-case `SET` latency of 0.25 ms (was 212 ms; reference 1.1 ms)
      and no memory spike.
    - Bytes per key: tiny string 250 -> 90 (reference 62), 100-byte string
      342 -> 199 (reference 158); 1M-field hash + 1M-member set 176 ->
      127 MB (reference 77 MB). Remaining gap: inline small keys and
      values instead of separate heap allocations.
12. [x] **Compatibility testing**: a CI matrix running real client test
    suites or smoke tests, job-queue end-to-end jobs, fuzzing of the RESP
    parser, RDB loader and AOF loader, and a soak test with memory-leak
    checks.
    Done 2026-12-08 (`compat/`, `fuzz/`, `scripts/soak.py`, CI jobs
    `compat` and `fuzz`, weekly `fuzz.yml`):
    - Passing: redis-py 8, Celery 5.7 (worker, broker and result backend),
      ioredis 6, node-redis 6, go-redis v9, Jedis 8, and Sidekiq 8 since
      RESP3 landed (same day).
    - Blocked, run in CI as an allowed failure: **BullMQ 6** (its scripts
      use streams: `XADD`, `XREAD`, `XRANGE`, `XTRIM`, `XLEN`, `XDEL`).
    - RESP3 was the other gap the suites found: Sidekiq 7+ refuses RESP2,
      node-redis 6 asks for RESP3 and didn't fall back (`NOPROTO`, then
      endless reconnects), redis-py 8 warned on every connection. Fixed by
      implementing RESP3.
    - Fuzzing found one bug, fixed: a crafted RDB/`RESTORE` payload with a
      huge LZF output length made the loader reserve that much memory up
      front (abort). Then about 15M runs without findings.
    - Soak, 12 minutes locally (6M operations, 8 workers, AOF on): after
      warm-up RSS 79 -> 82 MB (+2.9%), `used_memory` 30.3 -> 30.8 MB
      (+1.7%), keys flat. The 24-hour run is still to do; it runs on our
      own machine (GitHub-hosted jobs stop at 6 hours; the weekly workflow
      runs 4 hours).
13. [x] **Packaging and release**: static Linux binaries (x86_64 and
    aarch64) and macOS builds via GitHub Releases, a Docker image, a systemd
    unit, `cargo install`, version and commit in `INFO server`, and a
    changelog.
    - `.github/workflows/release.yml`: a `vX.Y.Z` tag publishes (GitHub
      release with SHA256SUMS and the CHANGELOG section, image on
      `ghcr.io/nameocean/nameokv`); a manual run builds and tests the same
      without publishing. Nothing has been tagged yet (2026-12-08).
    - Dry run 2026-12-08: musl binaries (cargo-zigbuild) are statically
      linked and pass a smoke test on x86_64 and on aarch64 under qemu; the
      systemd unit starts, keeps data across a restart; the image runs with
      extra flags. musl+mimalloc vs glibc on the runner: same within noise
      (SET -P16 ~490k vs ~475k req/s, GET ~52k both).
    - `build.rs` puts the commit, dirty flag and target in `--version` and
      `INFO server`; `mem_allocator` is `mimalloc` on musl, `libc` elsewhere.
14. [x] **Documentation**: a compatibility table (every command: supported,
    partial or missing), migration guide (moving an existing RDB or AOF
    across), configuration reference, benchmarks page.
    - `docs/commands.md` is generated by `scripts/gen_command_docs.py` from
      both servers' `COMMAND DOCS` (2026-12-08: 174 supported, 15 partial,
      86 missing of 275; the missing are mostly streams, geo, cluster,
      replication, vector sets, functions, hash-field TTLs, `SORT`).
    - `docs/migration.md`: RDB, AOF directory, and live copy with `MIGRATE`
      run on the old server (tested: TTLs, databases and packed encodings
      arrive intact). Writing it turned up a bug, now fixed: a single-file
      AOF from before 7.0 was ignored and the server started empty; it is
      now moved into `appendonlydir` with a manifest, as the reference
      server does, and the result loads in both.
    - `docs/configuration.md`, `docs/benchmarks.md` (`scripts/bench.sh`).
      Benchmark 2026-12-08 on the M3 Max: unpipelined ~105k vs ~77k req/s
      (latency-bound, NameoKV answers on all cores); pipelined mixed (lists
      and ZADD ahead, GET/INCR ~8% behind, p99 tails worse). The growth
      test's 0.25 ms maximum from item 11 didn't reproduce on a busy
      machine (2.5-6.4 ms, reference 3.5-10.6 ms; p99 equal), so the docs
      now quote p99.

## After MVP

- Client-side caching (`CLIENT TRACKING`, invalidation pushes); RESP3 itself is
  done (2026-12-08)
- TLS
- Keyspace notifications
- Streams (`XADD`, `XREAD`, consumer groups)
- Full ACL users and permissions
- Replication (`REPLICAOF`, PSYNC-compatible)
- Thread-per-core sharded keyspace
- Hash field TTLs (`HEXPIRE`, `HSETEX EX`)
- Sharded pub/sub
- Cluster mode
