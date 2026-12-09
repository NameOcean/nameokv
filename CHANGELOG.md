# Changelog

All notable changes to NameoKV. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[Semantic Versioning](https://semver.org/). A release is made by tagging
`vX.Y.Z`; the release notes are the matching section below.

## [Unreleased]

### Added

The first release, still unreleased. Everything below is new.

- **Protocol:** RESP2 and RESP3 (`HELLO 3`: maps, sets, doubles, push
  messages), pipelining, inline commands. Replies were diffed against the
  reference server reply by reply.
- **Data types:** strings, hashes, lists, sets, sorted sets, bitmaps,
  bitfields and HyperLogLog, with TTLs; about 200 commands (see the table in
  README.md).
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
  Multi-core: the keyspace is striped so commands on different keys run in
  parallel, and clients are served thread-per-core (`connection-threads`,
  one pinned thread per CPU by default).
- **Packaging:** static Linux binaries (x86_64, aarch64; mimalloc
  underneath), macOS binaries, a container image, a systemd unit.
- **Upgrades:** a single-file AOF from before 7.0 is moved into the
  multi-part layout on first start, as the reference server does.
- **Documentation:** a command compatibility table, a migration guide, a
  configuration reference and a benchmarks page in `docs/`.
- **Testing:** client suites in CI (redis-py, Celery, ioredis, node-redis,
  go-redis, Jedis, Sidekiq), fuzzing of the RESP parser and RDB/AOF loaders,
  a soak test.
