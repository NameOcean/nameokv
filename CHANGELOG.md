# Changelog

All notable changes to NameoKV. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[Semantic Versioning](https://semver.org/). A release is made by tagging
`vX.Y.Z`; the release notes are the matching section below.

## [Unreleased]

## [0.1.1] - 2026-12-15

### Added

- **`NX`, `XX`, `GT` and `LT` on `EXPIRE`, `PEXPIRE`, `EXPIREAT` and
  `PEXPIREAT`**, with the reference server's replies and errors. They
  were refused with `wrong number of arguments`. The AOF gets only
  deadlines that were set, as absolute times without the condition.

### Changed

- **Transactions run in parallel.** `EXEC` locks only the stripes of the
  transaction's keys and watched keys instead of the whole keyspace, when
  every queued command names its keys in its arguments; `WATCH` and
  `UNWATCH` no longer take the keyspace. Pipelined `MULTI`/`EXEC` went
  from 1.33M to 5.80M ops/s on 8 cores (Dragonfly 3.64M, Valkey with 8
  I/O threads 2.56M); see docs/benchmarks.md. Transactions with
  keyspace-wide commands, scripts, blocking commands or `SELECT` still run
  alone. `EXEC`'s time now shows in `INFO commandstats`.
- **Large RDB files load in parallel.** Keys are decoded on one thread
  and inserted by up to 8 workers, and the checksum is computed meanwhile
  (eight bytes per step, which speeds up `SAVE` too). A 2.4 GB RDB with
  20M keys loads in 1.45 s instead of 9.8 s (Redis 7.9 s, Dragonfly
  6.6 s).

### Fixed

- **A line break in an error or status reply no longer splits it.** Errors
  that quote an argument (`unknown command`) or come from a script sent it
  as it was, so the client read the rest as another reply. It is now a
  space, as in the reference server.
- **An `EXPIRE` that changes nothing is no longer a write.** On a missing
  key it was logged to the AOF, counted toward snapshots and aborted
  transactions watching the key. A time that overflows is an error in
  `PEXPIRE` too, and the error names the command that was called.
- **`PEXPIRETIME` and saved deadlines are exact.** They could come back
  1 ms early, and `EXPIRETIME` a whole second.
- **Numbers passed from Lua to `redis.call` keep their precision.** They
  were converted with Lua's `%.14g`, so `1797122799835123` became
  `1.7971227998351e+15`; now a whole number is written as an integer and
  any other as the shortest text that reads back the same, as the
  reference server does. BullMQ's delayed jobs, deduplication and relay
  store such numbers.
- **`HSCAN`, `SSCAN` and `ZSCAN` page every non-packed collection.** A
  hash, set or sorted set under 128 entries whose values were too long to
  pack came back whole whatever the `COUNT`; it now pages like the
  reference server's hashtable encoding (BullMQ's `getDependencies`
  relies on it). Packed collections still come back whole.

BullMQ's own test suite (1134 tests) passes against NameoKV with both
fixes; before them 13 failed.

## [0.1.0] - 2026-12-12

The first release. Everything below is new.

### Added

- **Protocol:** RESP2 and RESP3 (`HELLO 3`: maps, sets, doubles, push
  messages), pipelining, inline commands. Replies were diffed against the
  reference server reply by reply.
- **Data types:** strings, hashes, lists, sets, sorted sets, bitmaps,
  bitfields and HyperLogLog, with TTLs; about 200 commands (see the table in
  README.md).
- **Streams:** `XADD` (`NOMKSTREAM`, `MAXLEN`/`MINID` with `=`/`~` and
  `LIMIT`), `XLEN`, `XRANGE`, `XREVRANGE`, `XDEL`, `XTRIM`, `XREAD` with
  `BLOCK`. Trimming follows the reference server's 100-entry / 4 KB nodes,
  so `XLEN` after `MAXLEN ~` is the same. Streams load from and save to RDB
  files both ways (types 15, 19, 21 and Redis 8.6's 26) and DUMP/RESTORE.
  Consumer groups: `XGROUP` (`CREATE … MKSTREAM ENTRIESREAD`, `SETID`,
  `DESTROY`, `CREATECONSUMER`, `DELCONSUMER`), `XREADGROUP` (`>`, history
  IDs, `NOACK`, `BLOCK`), `XACK`, `XPENDING` (with `IDLE`), `XCLAIM`,
  `XAUTOCLAIM`, `XSETID` and `XINFO STREAM [FULL]|GROUPS|CONSUMERS`, with
  the same lag and read counters; group reads are logged to the AOF as
  their effects (`XCLAIM … FORCE JUSTID`, `XGROUP SETID`), as upstream.
  RQ (1.16, 2.x, 3.0) and BullMQ run on it.
- **Iteration:** `SCAN`, `HSCAN`, `SSCAN`, `ZSCAN` with the reference
  server's guarantees, in O(COUNT) per call.
- **Transactions:** `MULTI`/`EXEC`/`DISCARD`/`WATCH`.
- **Blocking commands:** `BLPOP`, `BRPOP`, `BLMOVE`, `BLMPOP`, `BZPOPMIN`,
  `BZPOPMAX`, `BZMPOP` and friends.
- **Lua scripting:** `EVAL`, `EVALSHA`, `SCRIPT`, with the `cjson`,
  `cmsgpack`, `bit` and `struct` libraries and `redis.setresp`.
- **Pub/Sub:** channels and patterns, with a 32 MB slow-subscriber limit.
- **Persistence:** RDB snapshots (reads versions 1-13, writes 11) and the
  multi-part AOF with group commit and rewrites, both interchangeable with
  the reference server's files; `DUMP`/`RESTORE`.
- **Memory limits:** `maxmemory` with all eight eviction policies, measured
  by a counting allocator.
- **Security:** `requirepass`, `AUTH`, protected mode, client limits and
  idle timeouts.
- **Introspection:** `INFO` (with version, commit and build target),
  `CLIENT`, `COMMAND`, `CONFIG GET|SET|REWRITE`, `SLOWLOG`, `MEMORY`.
- **Configuration:** a config file in the reference server's directive
  syntax; the stock file of the reference server loads unchanged.
- **Performance:** sorted sets on a counted B+tree (O(log n) ranks), one
  hash-ordered table for the keyspace, hashes and sets, with incremental
  resizing, so a growing table never stalls a write (see docs/benchmarks.md).
  Multi-core: each database is split into 1024 stripes so commands on
  different keys, multi-key commands such as `MSET` and Lua scripts run in
  parallel, and clients are served thread-per-core (`connection-threads`,
  one pinned thread per CPU by default). Small hashes, sets (including
  integer sets) and sorted sets use packed encodings. Commands are timed
  with the CPU's time stamp counter where it runs at a constant rate.
- **Packaging:** static Linux binaries (x86_64, aarch64; mimalloc
  underneath), macOS binaries, a container image, a systemd unit.
- **Upgrades:** a single-file AOF from before 7.0 is moved into the
  multi-part layout on first start, as the reference server does.
- **Documentation:** a command compatibility table, a migration guide, a
  configuration reference and a benchmarks page in `docs/`.
- **Testing:** client suites in CI (redis-py, Celery, ioredis, node-redis,
  go-redis, Jedis, Sidekiq), fuzzing of the RESP parser and RDB/AOF loaders,
  a soak test.

### Known limitations

- Not yet supported: the stream additions of Redis 8.2-8.6 (`XACKDEL`,
  `XDELEX`, `KEEPREF`/`DELREF`/`ACKED`, `XREADGROUP CLAIM`, `XADD IDMP`;
  an RDB with IDMP state loads without it), replication, TLS,
  ACL users, keyspace notifications, cluster mode, hash field TTLs,
  client-side caching, `FUNCTION`/`FCALL`, `SORT`, geo commands. A config
  file that turns on replication, TLS, ACL users or keyspace notifications
  stops startup instead of being ignored. See `docs/commands.md`.
- Many clients pipelining commands on one single key are slower than on
  Redis with I/O threads: the key's data passes between cores.
- Pipelined `MULTI`/`EXEC` is slower than on single-threaded Redis: a
  transaction takes the whole keyspace.
- A string key takes more memory than in Redis or Valkey, and loading a
  large RDB at startup takes longer. While the keyspace grows, the rare
  slowest request can take a few milliseconds longer than on Redis (p99
  is the same). See docs/benchmarks.md.

[Unreleased]: https://github.com/NameOcean/nameokv/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/NameOcean/nameokv/releases/tag/v0.1.0
