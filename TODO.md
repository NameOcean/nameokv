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

## Next: performance (started 2026-12-09)

Goal: launch with the claim "fast in most areas" backed by the hizir
comparison (`docs/benchmarks.md`, "Comparison"). Every number below is from
hizir: server on cores 0-7, memtier on the other CCD, 200 connections.

**Next: per-command overhead (found 2026-12-20).** Garnet 2.2.15 is 2%
ahead pipelined (7.41M vs 7.24M) on 13% fewer cycles per request; the
profile in `docs/benchmarks.md` ("Why Garnet is ahead with pipelining")
puts ~40% of NameoKV's cycles in per-command overhead and ~10% in the
lookup itself. In order of size:
1. ~~Dispatch once~~ **done 2026-12-20 (`13bcb78`)**: the command index is
   looked up once per call, the uppercase name comes from a table
   (`introspect::upper_name`), the slot from the index (`slot_at`, no
   `slot_meta` search), `run_shared` takes the index, and precomputed
   flags (`CONNECTION`, `RELATIVE_EXPIRY`) skip the connection commands and
   the expiry rewrite. Measured with `fab bench-perfstat --variant
   nameokv-dev` (P=16): instructions per request 5,267 -> ~4,845 (-8%),
   6.92M -> 7.03-7.23M requests/s (+2-4.5%); `execute_command` self
   11.9% -> 4.2%.
   - Tried and reverted (`25f40b2`, `8239d58`): `dispatch`'s name match
     as a table of handler functions by index. Same instructions per
     request (~4,845), 6.98M vs 7.03M: rustc already turns the match
     into a jump, and the indirect call stops the handlers from being
     inlined. `run_shared`'s closure (9.9% self) is the handlers' own
     work, not the match.
   - Done 2026-12-21 (`a43d80b`): `clock::coarse_ms` (read for every
     command by the key's access stamp and the client's last-command
     time) comes from the time stamp counter where `mono_ns` uses it,
     instead of the vDSO's `CLOCK_MONOTONIC_COARSE`, which was 7.7% of
     the cycles. [vdso] gone from the profile; ~4,720 instructions per
     request, 7.03-7.24M (avg 7.14M, +1.5%).
2. ~~Borrowed arguments~~ **done 2026-12-21 (`f37ea82`)**, as reused
   buffers rather than slices of the input: `parse_command_into` refills
   the `Vec`s of a per-connection `ArgBuffers` (up to 16 arguments of
   4 KiB kept), and `execute_command_in` runs on them, so no handler
   changed. ~4,355 instructions per request (-7.6%), 7.34-7.54M
   (avg 7.43M, +4%); Garnet measured right after: 7.38-7.62M (avg
   7.52M), ~3,450 instructions, on 7 cores. Values are still copied once
   into the store (`a[2].clone()`); slices of the input would save that
   copy too, but need every handler changed.
3. ~~Replies written into `output` directly~~ **tried 2026-12-21, not
   worth it now**: a static "OK" (`Frame::Simple` as `Cow<'static, str>`,
   `34ef4f4`, reverted) gave the same ~4,355 instructions per request
   and 7.33M vs 7.43M (noise); `Frame::encode` is 0.6% of cycles and
   GET's `to_vec` of a 32 B value about 1% by estimate, below the
   run-to-run spread (±1.5%) and needing MULTI/Lua kept on `Frame`.
   Also tried: the coarse clock once per batch of commands (`95f45ed`,
   reverted): 7.37M, noise; the ~10% of cycles perf shows on `RDTSC` in
   `execute_command_in` is skid from the command's work around it.
   What is left between us and Garnet (~4,355 vs ~3,450 instructions per
   request) is spread over `Table::find` (4.9%), `Part::get` (4.5%),
   the handlers, `arity`, `parse_command_into`: no single item above 5%.
4. One stripe guard for single-key commands (no `Vec<MutexGuard>`).
5. Statistics, the slow-log clock and `note_client_state` once per batch
   (per command when MONITOR/slowlog thresholds need it), and skip
   `notify::Scope::flush` when notifications are off.
Measure each with `fab bench-build` + `fab bench-perfstat --variant
nameokv-dev` (instructions per request: 5,067 now, Garnet 3,499).

**Done so far (2026-12-09).**
- foldhash instead of SipHash, one table lookup in `Store::get`/`set`,
  cheaper eviction clock (commit `915aeeb`).
- Striped keyspace (`106510b`, `1f9f1b3`, `2d49110`): each database is 64 stripes (`db.rs`:
  `Store`, `Part`, `Stripe`, `stripe_of` = low 6 bits of `scan::hash`).
  The keyspace sits behind an `RwLock` (`Db::lock` = exclusive,
  `Db::shared` = shared). Commands whose keys are all in their arguments
  run in `cmd/mod.rs::run_shared`: keyspace shared, only their keys'
  stripes locked (`Store::lock_stripes`, a bit mask, locked lowest first),
  command code sees them through the `Keys` trait (`StripeView`).
  Everything else (`KEYSPACE_WIDE`, `NEEDS_WHOLE_DB`, blocking commands,
  container commands such as OBJECT, MULTI/EXEC, scripts) still takes the
  keyspace exclusively through `run_locked`. WATCH/blocked-client state
  lives in `Signals` (own mutex, atomic counters so writes skip it).
- Result, GET/SET 1:10, 32 B, 1M keys: `-P 16` 955k -> 5.37M ops/s
  (Dragonfly 5.15M, Valkey io8 3.66M); unpipelined 707k -> 910k (Valkey
  io8 1.03M, Dragonfly 1.05M).

Benchmarking rules for whoever picks up a task below:
- `fab bench-build` builds the local `HEAD` (pushed) into
  `/opt/kvbench/nameokv-dev`; `fab bench-run --workload types --servers
  "nameokv-dev valkey-io8 dragonfly" --quick` compares; `fab bench-profile
  --variant nameokv-dev --args "<memtier args>"` records a perf profile
  (reports under `/opt/kvbench/profiles/`). See the KB runbook
  `runbooks/kvbench-hizir.md`.
- hizir has **one** `nameokv-dev` slot and one benchmark at a time: two
  agents must not build or run there at the same time (one would measure
  the other's binary). Check `fab bench-status` first and take turns.
- `cargo test --release`, `cargo clippy --release` clean, and the client
  suites (`compat/run.sh ioredis node-redis go-redis`, plus redis-py /
  celery / sidekiq where installed) before each push. Commit + push after
  every working step.

### Task A: Lua scripts (EVAL/EVALSHA) fast and parallel

**Done 2026-12-09** (`602428c`, `da2fbcd`). EVALSHA INCR+EXPIRE, quick
hizir run: 809k unpipelined (Valkey io8 673k, Dragonfly 869k), 2.85M with
`-P 16` (Dragonfly 2.62M); numbers and the undeclared-key rule are in
`docs/benchmarks.md` ("Lua scripts in parallel") and the README's
scripting section. What was done:
- A pool of Lua states (one per core, `script/mod.rs` `Engine::acquire`),
  shared script cache, each state compiling on first use; `SCRIPT FLUSH`
  and EVAL-cache eviction mark scripts dead. `Controls` tracks each state
  for `BUSY`/`SCRIPT KILL` (KILL stops the slow scripts only); the hook
  counts slow scripts so the per-command check is one atomic load.
- `cmd/script.rs::eval_shared`: keyspace shared, then a Lua state, then
  the `KEYS` stripes. Undeclared keys, keyspace-wide commands (incl.
  `SELECT`, `PUBLISH`) and writes to values over 128 elements / 64 KB move
  the run to the exclusive path (`Script::needs_exclusive` remembers it).
  After a write: higher stripes are locked in order, lower ones only tried
  (`StripeView::extend`); on failure the undo log (old values saved before
  each write) is applied first. Writes reach the AOF as one batch
  (`Aof::feed_batch`) at the end, under the stripe locks.
- `redis.call`: per-command flags (`CmdInfo`) computed once, reused
  argument and name buffers, `dispatch` called directly; the
  command-index cache keeps four entries.
- Not done: reusing the KEYS/ARGV tables (~3% of the pipelined profile;
  a reused table would keep fields a script added to it). In the profile
  that is left, allocation (~12%), mlua value handling and Lua itself
  dominate.

The plan as it was written:

Where we stood: `EVALSHA` doing INCR+EXPIRE on one key
(`bench/compare/run.sh`, "Rate limiter"), after the striped keyspace
(2026-12-09 quick run): 334k ops/s unpipelined (Valkey io8 673k, Dragonfly
869k) and 371k with `-P 16` (Valkey io8 896k, Dragonfly 2.62M), using
~1.4-2.8 cores. Everything else is now on the parallel path, so this is the
largest gap left.

Why it is slow:
1. **Everything is serialized twice.** `EVAL*` is in `KEYSPACE_WIDE`
   (`cmd/mod.rs`), so it takes the keyspace exclusively, stopping every
   parallel command. And there is one Lua state behind one mutex
   (`db.scripting()`, `script/mod.rs` `Engine::lock`), so scripts never run
   in parallel even with each other.
2. **Per-`redis.call` overhead** (`cmd/script.rs::call`): argument
   strings copied into fresh `Vec`s, the name uppercased twice,
   `table::arity_of` lookup, `NOSCRIPT.contains`, `may_write` (linear scan
   of `WRITE_COMMANDS`), `normalize_relative_expiry` (moves the Vec),
   `run_locked` (a long name `match` before `dispatch`), then `to_lua`.
   `set_args` builds new KEYS/ARGV tables per call.

What to do, in this order (measure after each step with a profile):
1. **Cut per-call overhead.** Use `introspect::command_index` +
   `command_flags` (`cmd/mod.rs`, computed once per command) instead of the
   name lists; uppercase once; reuse the argv buffers and the KEYS/ARGV
   tables; call `dispatch` directly for commands `run_shared` would accept
   instead of going through `run_locked`'s match. Target: the remaining
   profile is dominated by Lua itself and the command bodies.
2. **A pool of Lua states** instead of one: one per runtime worker thread
   (or N = available_parallelism), each with the same libraries and
   `redis` table. The script cache (`SCRIPT LOAD`, sha -> source + flags)
   stays shared; each state compiles a sha lazily on first use.
   `SCRIPT FLUSH` must clear every state; `SCRIPT KILL` / `BUSY` (the
   `Control` in `script/mod.rs`) must track running scripts per state, not
   one global "running" flag (`wait_for_script` in `cmd/mod.rs` and
   `Db::try_lock` read it).
3. **Run scripts on the shared path.** A script gets the keyspace shared
   plus the stripes of its declared `KEYS` (`introspect::stripe_mask`
   already handles `eval`'s numkeys). `redis.call` then runs on that
   `StripeView` like `run_shared` does (write signalling via `Signals`,
   AOF feed under the stripe lock; keep the script's MULTI/EXEC wrapping
   in the AOF that `client.script_multi` does today).
   - **Undeclared keys.** Standalone Redis lets scripts touch keys not in
     `KEYS`, and real libraries do it (BullMQ builds keys from a prefix in
     `KEYS[1]`). Dragonfly refuses them by default
     (`--default_lua_flags=allow-undeclared-keys` to allow). We must stay
     compatible: when a script touches a key outside its stripes and has
     **not written yet**, abort the run (nothing changed), remember its
     sha as "needs exclusive", and rerun it on the exclusive path; later
     calls of that sha go exclusive directly. If it **has already written**,
     a key in a stripe above every held one can be locked in order
     (safe); otherwise an ordered lock is impossible: design the fallback
     (e.g. an undo log for the writes so far, then rerun exclusively) and
     write the reasoning down. Never leave a half-run script's writes.
   - `SELECT` inside a script, `redis.call` of a keyspace-wide command
     (FLUSHALL, KEYS, SCAN, ...), `#!lua flags=no-writes` and
     `allow-oom`, `EVAL_RO`: all must keep today's behaviour; anything
     that can't run on a `StripeView` triggers the same "rerun
     exclusively" path.
   - Blocking commands are already refused inside scripts; keep it.
4. **Tests**: scripts touching undeclared keys (before and after a write),
   two scripts on different keys running at the same time (a test like
   `db::tests::shared_and_exclusive`), SCRIPT KILL of a long script while
   others run, SCRIPT FLUSH with several states, AOF replay of a script's
   writes, WATCH invalidation by a script write. The existing script tests
   in `cmd/tests.rs` and the compat suites (BullMQ is allowed to fail on
   streams only; Sidekiq and Celery use Lua) must pass.

Done when: EVALSHA INCR+EXPIRE unpipelined at or above Valkey io8, and
with `-P 16` within 20% of Dragonfly or better; numbers and the
undeclared-key rule written in `docs/benchmarks.md` and the docs on
scripting.

### Task B: Hashes (speed and memory: compact small hashes)

**Done 2026-12-09** (`fc42058`). Full hizir memory run: 1M hashes of
10 x 32 B at 530-544 RSS bytes/key (was 1,615; Redis 505, Valkey 511,
Dragonfly 530), `used_memory` 456. Quick `types` run: HSET+HGET 960k
unpipelined, 6.98M with `-P 16` (was 936k / 6.26M). Numbers in
`docs/benchmarks.md` ("Small hashes packed"). What was done:
- `dict.rs`: `Dict` is `Packed(Box<[u8]>)` (u32 count, then varint-length
  field/value pairs, linear search) or `Table(Box<Table>)`, 16 bytes, held
  in `Value::Hash` without the old box (`size_of::<Value>()` stays 24, a
  test checks both). Converts on the write that passes a limit, never back.
  The API gives `&[u8]`; `insert_from` copies only into the buffer.
- Limits are process-wide atomics (`dict::limits`/`set_limits`, set at
  startup from the config and by `CONFIG SET`); in tests they are per
  thread, so a test can run with limits 0 (`hash_commands_on_tables` reruns
  the hash tests that way). Config file, CLI flags, `CONFIG GET/SET/
  REWRITE`, `ziplist` aliases.
- RDB/DUMP write packed hashes as `TYPE_HASH_LISTPACK` (integers in the
  integer encodings, `packed::encode_listpack`); Redis 8.6 loads our RDB
  and DUMP payloads and we load its (checked locally). Loading builds the
  packed buffer in one go (`Dict::from_pairs`). Listpack back-length sizes
  now follow `lpEncodeBacklen` (2 bytes below 16383, not up to it).
- `OBJECT ENCODING` reports the real encoding; `MEMORY USAGE` counts the
  packed buffer.
- Linear search at 512 fields: `HGET` of the last of 500 fields on one hot
  key 264k ops/s locally (Redis 8.6: 237k; as a table: 928k), so the
  defaults stay as upstream's.
- Step 5 done too (`f62e583` sets, `2db4366` sorted sets): intset /
  packed strings / table for sets, packed / B+tree for sorted sets, all
  limits in `limits.rs` (config file, `CONFIG SET`, old `ziplist` names),
  RDB/DUMP in upstream's intset and listpack types (11, 17, 20; Redis
  8.6 loads them). Full hizir memory run, RSS bytes/key: sets of 10 x 32 B
  520-525 (Redis 443), integer sets 194-198 (Redis 102), sorted sets
  527-532 (Redis 443); `used_memory` level with Redis except integer
  sets. The rest is per-key overhead (strings show it too): see
  "Remaining gap" in item 11.
- Seen on the way, not fixed: extreme scores are formatted in full in
  replies (`ZSCORE` of 1e300 gives 301 digits; Redis says `1e+300`), in
  `nameokv_protocol::format_double`. The stored value is exact.

The plan as it was written:

Where we stand: speed is no longer the problem. The 2026-12-08 run
(global lock) had HSET+HGET at 515k / 632k (`-P 16`); after the striped
keyspace (2026-12-09 quick run, `docs/benchmarks.md`) it is 936k
unpipelined (Valkey io8 1.03M, Dragonfly 1.10M) and 6.26M with `-P 16`
(Valkey io8 3.31M, Dragonfly 5.48M). Memory is the gap: 1M hashes of
10 x 32 B fields cost **1,615 RSS bytes per key** (Redis 505, Valkey 511,
Dragonfly 530).

Why: a hash is `Value::Hash(Box<Dict>)` (`db.rs`) and `Dict` is a full
open-addressing `Table<(Vec<u8>, Vec<u8>)>` (`table.rs`, `struct Dict`)
from the first field. One small hash = the Box, the table's arrays, and
two heap `Vec`s per field (24 B header + allocation each). Redis/Valkey
keep hashes up to `hash-max-listpack-entries` (512) fields of at most
`hash-max-listpack-value` (64) bytes in one contiguous listpack.

What to do:
1. **Compact encoding inside `Dict`.** Make `Dict` an enum: `Packed` (one
   contiguous buffer, e.g. `Vec<u8>` or `Box<[u8]>` of length-prefixed
   field/value pairs, varint lengths, linear search) and `Table` (today's).
   Start packed; convert to `Table` when the field count passes the
   entries limit or a field/value passes the value limit; never convert
   back (as Redis). Defaults 512/64 like Redis 8, or lower if profiling
   shows linear search hurting at 512 (Dragonfly and Valkey both use a
   listpack here; measure HGET on a 500-field hash).
2. **API change.** `Dict` hands out `&Vec<u8>` today (`get`, `get_mut`,
   `iter`, `keys`, `values`, `at`, `random`, `scan`, `FieldRef`). A packed
   buffer can only give `&[u8]`; switch the API to `&[u8]` and replace
   `get_mut` with update methods (`HINCRBY`, `HINCRBYFLOAT`, `HSETNX`,
   `HSET` overwrite). Callers: `cmd/hash.rs`, `cmd/keys.rs` (OBJECT
   ENCODING, COPY, DUMP/RESTORE), `cmd/memory.rs`, `cmd/scan.rs`
   (`hscan`), `rdb/encode.rs`, `rdb/decode.rs`, `rdb/tests.rs`, `db.rs`.
3. **Behaviour to keep / fix.**
   - `HSCAN` on a packed hash returns everything with cursor 0 (as Redis
     does for listpacks); `HRANDFIELD` with negative and positive counts.
   - `OBJECT ENCODING` must report the real encoding (`listpack` vs
     `hashtable`); `cmd/keys.rs::encoding` guesses it from sizes today.
   - `MEMORY USAGE` / `INFO memory` accounting (`cmd/memory.rs`, the
     `Hash` arm, `table_bytes`).
   - Config: `hash-max-listpack-entries` / `-value` (and the `ziplist`
     aliases) are accepted and ignored in `conffile.rs`; wire them to the
     live config (`CONFIG GET/SET` too) and use them for the conversion.
   - RDB: write small hashes as `RDB_TYPE_HASH_LISTPACK` (16) so files
     stay compatible and load faster; reading already accepts it
     (`rdb/decode.rs`, `TYPE_HASH_LISTPACK`), so loading can keep the
     packed bytes' contents without building a table. Round-trip tests with Redis-written files.
   - Field expiry (`HSETEX`/`HGETEX`, `cmd/hash.rs`) doesn't store per-field
     deadlines today; keep that as is, but don't design the packed format
     so that adding them later needs a rewrite (Redis converts hashes with
     field TTLs to `listpackex` / hashtable).
4. **Avoid the double allocation.** `Value::Hash(Box<Dict>)` plus a packed
   buffer is two allocations for a one-field hash. Check `size_of::<Value>()`
   and the table slot size: if `Dict::Packed(Box<[u8]>)` fits without the
   outer Box, drop it; otherwise measure which costs less.
5. **Same idea, optional:** small sets (`Members`: Redis uses intset /
   listpack) and small sorted sets (`ZSet`: listpack up to 128) have the
   same per-element overhead. Do hashes first; note numbers for the others.
6. **Tests**: conversion at the limits (entries and value length, both
   directions of HSET growth, HINCRBYFLOAT pushing a value past 64 B),
   every hash command on both encodings (run the existing hash tests twice,
   once with limits 0 so everything is a table), RDB round trip of both,
   DUMP/RESTORE, OBJECT ENCODING, CONFIG SET of the limits at runtime
   (affects new conversions only).

Done when: `fab bench-run --workload memory` shows 1M hashes of 10 x 32 B
at or below ~550 B/key, HSET+HGET no slower than today (936k unpipelined,
6.26M with `-P 16` in the quick run), no command slower than today on big
hashes; numbers in `docs/benchmarks.md`.

Tasks A and B touch different files (A: `cmd/script.rs`, `script/`,
`cmd/mod.rs`; B: `table.rs`, `cmd/hash.rs`, `cmd/keys.rs`,
`cmd/memory.rs`, `rdb/`, `conffile.rs`, `db.rs::Value`), so they can run
side by side in separate branches; only hizir has to be shared in turns.

### Task C: more speed elsewhere (found 2026-12-09)

Where the time goes now, from the hizir profile of GET/SET 1:10 with
`-P 16` after the stripe fix (`/opt/kvbench/profiles/nameokv-dev-2026-12-09-000449`,
build `1f9f1b3`; the `2d49110` tweaks already removed part of the
`execute_args` cost): kernel send path ~21% (`sendto` per reply batch),
kernel receive ~13%, `execute_args` self 23%, an unresolved `0x9fd` 10%
(called from `execute`, `lock_stripes` and `normalize_relative_expiry`:
almost certainly the vDSO `clock_gettime`), `memcmp` 4.6%, malloc/free
~5%, `Table::find` 4.3%, parsing ~5%, `lock_stripes` 5.5% with children.
Pipelined we use 6-6.7 of 8 cores at 7.4M ops/s; unpipelined 6 cores at
0.94M (Valkey io8 uses ~7.7 for 1.04M), so unpipelined is about latency
and wake-ups, not CPU per command.

**Measure first** (hizir, taking turns with tasks A and B): a profile of
the unpipelined case, `fab bench-profile --variant nameokv-dev --args
"--ratio=1:10 --pipeline=1 -t 8 -c 25"`, and `perf report --sort dso` to
confirm what `0x9fd` is. Each item below: implement, `fab bench-build`,
compare `nameokv-dev` with the previous build on `getset` and `types`
(`--quick`), keep it only if it wins, commit + push.

**Progress 2026-12-09.**
- Unpipelined profile measured (`/opt/kvbench/profiles/nameokv-dev-2026-12-09-022212`,
  1:10, `-t 8 -c 25`): 939k ops/s, server 7.4 cores, almost all of it in
  the kernel (TCP, netfilter on loopback, `ktime_get` 4%); user space is
  `execute` 3.5%, `0x9fd` 2.2% (confirmed: `[vdso]`, i.e.
  `clock_gettime`), stripe guard drop 1%. `profile.sh` now also writes
  `report-dso.txt`. So unpipelined is not won by CPU per command.
- Item 2, first part (`cb02b62`): `parse_command` reads arrays of bulk
  strings straight into the argument list (no `Frame` per argument, no
  `into_args` copy), CR-scan for CRLF; `normalize_relative_expiry` returns
  at once for non-expiry commands and reads the clock only when
  converting. Quick hizir runs against `e5e67a4`
  (`bench/compare/results/dev-perf/`): GET/SET with `-P 16` +5-8% in
  every case (e.g. 1:10 32 B 200 conns 7.63M -> 8.19M), unpipelined
  unchanged (±2%), types `-P 16`: LPUSH+RPOP +6%, HSET+HGET +8%, EVALSHA
  +4%; ZADD on one key -5.7% (one run, one hot stripe; recheck).
- Found: unpipelined at 50 connections our p99 is 0.31-0.37 ms against
  Valkey io8's 0.06-0.08 ms with nearly the same p50 (0.063 vs 0.055):
  a wake-up/scheduling tail, which points at item 3, not CPU.
- MSET fixed (item 6, `81c1217`, `f8dbba7`): `MSET 10 keys` gained nothing
  from pipelining (621k / 630k). Profile (`-P 16`, thread-per-core):
  `Mutex::lock_contended` 22% from `lock_stripes`, 2.7 of 8 cores busy:
  each MSET holds ~10 of 64 stripes, so concurrent ones nearly always
  overlap (and on thread-per-core a sleeping thread stalls all its
  connections). Now 1024 stripes; `StripeMask` keeps up to 15 stripes in a
  sorted inline list, a heap bitset beyond. A plain 128-byte bitset cost
  single-key pipelined commands 3-4%; the inline list took that back.
  Eviction samples and RANDOMKEY pick the first non-empty stripe from a
  random one (was a weighted walk over all stripes, too slow at 1024).
  Quick hizir runs against `0f8e739`: MSET `-P 16` 646k -> 1.92M (p99
  7.4 -> 2.6 ms; Valkey io8 400-620k, Redis io8 up to 835k), unpipelined
  666k -> 835k; GET/SET -0.6% (36 cases; two 1 KB cases -3 to -4%), other
  single-key types -0.4 to -2.2%: within the ±2% of quick runs or a small
  real cost of 64 -> 1024 stripes in cache; recheck with full runs. An empty
  server uses ~2 MB more (16 databases x 1024 stripes: 1.0 -> 3.1 MB).
  Full hizir runs, 64 (`0f8e739`) vs 1024 stripes (`f8dbba7`, `78026a9`),
  medians of 3: memory per key the same for every type (strings 142 RSS
  / 122 `used_memory`, hashes 507/459 vs 509/460, sets 505/431, intsets
  165-167/140-141, zsets 507/444); startup of the 20M-key RDB 10.4 s vs
  10.2 s (a first 1024 run spread 10.5-13.0 s; rerun 10.21-10.23 s).
- Strings RSS 142 B/key (131 in the `2db4366` run): investigated and
  fixed (`3ed967f`). Not thread-per-core (same build, both runtimes: 141 /
  142) and not the parser (`e66107d` and `cb02b62` both 142/122); the
  release binary still gives its 126/116 of 2026-12-08 and Redis its
  106/105, so hizir is stable. The `2db4366` 131 can't be reproduced from
  that source today (142); that run measured some other binary. A local
  `used_memory` bisect at 10M keys (requested bytes, platform-independent)
  put the rise at the striped keyspace: 116 before (`915aeeb`), 120 after
  (`1f9f1b3`), 123 at `f8dbba7`. Two per-table costs that multiply with
  the number of tables:
  - a run of slots past the last home pushed onto a full slot `Vec`,
    doubling its capacity for a slot or two; one table is all or nothing,
    but over 1024 stripes about a third of the arrays were 2x. Now grows by
    8 slots (`TAIL`), with a test over 300 tables;
  - every chunk after the first was allocated at the full 1024 entries;
    the last chunk of each of 1024 tables held ~half a chunk of room
    (~3 B/key at 10M). Chunks now grow like a `Vec` up to 1024.
  Full hizir run (`3ed967f` vs `f8dbba7`, medians of 3), RSS / used:
  strings 128/118 (was 142/122), hashes 499/453 (509/460), sets 497/424
  (505/431), intsets 155/134 (167/141), zsets 502/438 (507/444). Speed
  unchanged (quick: GET/SET +1.2%, types +0.9%). Still above Redis's
  106 for strings: that's item 7.
- Item 3 (c) done (`94a68f2`, `cdbafcb`, `0f8e739`): thread-per-core is
  the default. The accept loop hands each connection round-robin to one
  of `connection-threads` threads (0 = one per CPU of the affinity mask),
  each running a `current_thread` runtime, pinned to its CPU on Linux; a
  connection never moves. No `SO_REUSEPORT` needed. Unpinned, unpipelined
  1000 connections got a worse p99 (1.6 -> 3.7 ms: two threads sharing a
  core can't hand off work); pinning fixed it. Quick hizir runs against
  the work-stealing runtime (`cb02b62`; `bench/compare/results/dev-perf/`):
  GET/SET +14.3% over 36 cases, types +9.9%, none slower, no p99 worse.
  Unpipelined 50 connections 803k -> 1.20M, p99 0.31 -> 0.07 ms (Valkey io8
  1.01M / 0.06 ms, Dragonfly 1.0M); unpipelined types +15-20%. Blocking
  wake-ups, pub/sub and CLIENT KILL across threads checked by hand and by
  the ioredis/node-redis/go-redis suites. Known trade-off: a client waiting
  on a slow script (`busy-reply-threshold`) holds its whole thread, as the
  reference server holds everything. Still open from item 3: (a) the
  4-branch `select!` per loop turn, (d) io_uring.
- Item 1 done (`d9496b0`): the keyspace lock is a `ShardedRwLock`
  (readers count on their thread's own 128-byte line, a writer raises a
  flag and waits for every shard to drain; readers that meet a writer
  sleep on its mutex) and `dirty` a `ShardedCounter`. Quick hizir runs
  against `3ed967f`: GET/SET +3.9% over 36 cases, `-P 16` 32 B +7 to
  +12.6% (1:1 200 conns 7.91M -> 8.91M), 1 KB `-P 16` +2 to +5%;
  types +2.2% (LPUSH+RPOP `-P 16` +11.4%, HSET+HGET +8.9%, SADD +5.2%);
  unpipelined unchanged (±2%). `perf c2c` not run: the A/B settles it.
- Tried and reverted (`aa419ce`): a per-thread pool of reply buffers
  for GET/MGET/HGET/HMGET/HGETALL/LINDEX so the value copy needs no
  allocation. Quick runs against `d9496b0`: GET/SET -1.6%, types -1.1%,
  nothing faster: mimalloc's fast path is as cheap as the pool. Only
  writing straight into the output buffer (no copy at all) could win.
- Clock reads (item 2, `1c32de9`): the pipelined GET/SET profile of
  `a74a064` (`/opt/kvbench/profiles/nameokv-dev-2026-12-09-133153`, 1:10
  `-P 16`) had the vDSO `clock_gettime` at 9.9%: two reads per command
  (start and end, for commandstats/slow log). Command timing now uses the
  TSC (`clock::mono_ns`, Linux x86_64 with `constant_tsc`+`nonstop_tsc`,
  calibrated 2 ms at startup, as Redis's `monotonic.c`); the time a
  command sees is read lazily on first `clock::now()` (a GET of a key
  without a TTL reads none); LRU/LFU stamps and client idle/age use
  `CLOCK_MONOTONIC_COARSE`. Smoke-checked on hizir: commandstats, slow
  log, `PX` expiry, `OBJECT IDLETIME`, `CLIENT LIST` idle. Quick runs
  against `d9496b0`: GET/SET +1.2% (`-P 16` +3 to +6% in 15 of 18
  cases, unpipelined -1% on average, within noise), types +2.0%
  (LPUSH+RPOP `-P 16` +7.9%). Same profile, next in line:
  `drop_in_place<StripeView>` 7% + `Vec<MutexGuard>` drop 4.7% (stripe
  unlock), `execute_command` self 13% (the name compared again and again:
  QUIT, auth list, MULTI list, a 14-arm match, `may_write`,
  `command_index`, then `dispatch`'s match).
- Stripe unlock (`78e6485`): annotating showed ~90% of the
  `StripeView` drop on the unlock's `xchg` (a full barrier waiting for the
  command's stores to lines other cores had). `Stripe` is now
  `repr(C, align(64))` on Linux (two lines; lock and hits/misses in the
  first), and a read stores the LRU/LFU stamp only when it changed.
  Quick runs against `1c32de9`: GET/SET +2.5% (1:1 32 B `-P 16` +7 to
  +8%), types +1.1% (SADD `-P 16` +9%), nothing below -1%.
  `profile.sh` now writes `report-annotate.txt` too.
- Rivals, 2026-12-09 (quick: 1 x 5 s per case; NameoKV `78e6485` run
  ~30 min before Redis 8.12.2 io8, Valkey 9.2.1 io8, Dragonfly v2.1;
  `bench/compare/results/dev-perf/*-rivals-78e6485.csv`). Geomean of
  NameoKV over each: GET/SET (36 cases) Redis io8 +50%, Valkey io8
  +72%, Dragonfly +41%; types (12) +33% / +70% / +32%. Unpipelined
  +2 to +26% over every rival (1.10-1.23M ops/s), p99 equal or lower.
  `-P 16` 32 B: 9.2-10.1M against 3.0-6.5M. Behind in two cases, both
  one hot key with `-P 16`, all clients on one stripe: ZADD+ZRANGEBYSCORE
  1.13M vs Redis io8 1.58M (-28%, p99 5.95 vs 2.32 ms) and
  SADD+SISMEMBER 4.73M vs 6.22M (-24%). Still behind outside speed:
  memory per string key (128 vs Redis 106, Valkey 81; item 7) and
  startup (10.2 s vs 6.4-8.7; item 8). Next: one hot key (what Redis
  io8 does faster on a single thread: the stripe lock handoff between 8
  threads), and a full run to replace `docs/benchmarks.md`'s first look.
- One hot key: done 2026-12-15 (`730ebd9`) with flat combining
  (`Store::with_stripe`: waiters queue jobs on the stripe, the holder runs
  them). Laptop `-P 16`: SADD 0.55M -> 1.4M (client-bound; Redis io8
  1.41M), ZADD 0.28M -> 0.80M (Redis io8 0.42-0.48M). To do on hizir
  after the soak: types workload against `1231248` and the rivals
  (memtier isn't client-bound there). Earlier: tried twice and reverted. Profile (SADD+SISMEMBER on one
  key, `-P 16`, 1M members): 2.9 of 8 cores busy, waiters asleep on the
  stripe's futex (`lock_contended` 8.3%, syscalls ~10%). (1) Spinning on
  `try_lock` with backoff before sleeping (`8f27ef1`): 8 cores busy but
  1.41M ops/s vs 1.55M (spinners slow the holder). (2) Keeping a
  pipeline's stripes locked across consecutive commands on them
  (`e19bc44`): SADD `-P 16` 4.73M -> 3.11M, ZADD -7%, MSET -13% (the
  others sleep longer). The limit is the key's data passing between
  cores with every command; Redis io8 (6.22M) runs every command on one
  thread. Closing that gap means sending a hot stripe's commands to the
  thread that owns it (Dragonfly-style shards, which Dragonfly itself
  gets only 2.45M from here), a redesign of the execution model.
  Decided 2026-12-09: accepted for now (behind only Redis io8 there;
  level with or ahead of Valkey io8 and Dragonfly).
- Tried and reverted (`c90bbc8`): per-command counters (client `cmds`,
  command `calls`/`nanos`) as plain load+store on per-thread shards
  instead of locked adds. Quick runs against `78e6485`: +0.1% / -0.4%.
  The samples after a locked add are the wait for the command's earlier
  stores; removing it moves the wait to the next barrier.
- Tried and reverted (`9aee2d6`): keeping the shared keyspace guard
  across a pipeline's commands (TODO item 1's first fix; two of the four
  barriers per command gone). Quick runs against `78e6485`: -0.0% /
  -0.1%. With `c90bbc8` that makes two: on this path the cost is the
  command's stores to lines other cores had, not the barriers that
  collect them. Profile of `78e6485` (`nameokv-dev-2026-12-09-154845`,
  1:10 `-P 16`, 7.25M ops/s, 9.7 cores): kernel send path ~28%
  (`sendto` per batch, loopback TCP), `execute_command` 53% inclusive.
  What is left on the command path is small and spread out; bigger
  steps are structural: keys owned by one thread (no cross-core data),
  or batching the send syscalls (io_uring, item 3 (d)).
- Structural options weighed (2026-12-09), not started. Unpipelined
  profile of `78e6485` (`nameokv-dev-2026-12-09-161021`, 1:10 `-t 8 -c
  25`, 1.12M ops/s, 9.1 cores), inclusive: `sendto` 62% (of which the
  loopback delivery to the client, `net_rx_action`, 37%, and Docker's
  netfilter rules 8.7%), `recvfrom` 8.4%, `epoll_wait` 7.2%, command
  execution 10%. (a) io_uring (item 3 (d)) can save the syscall
  entries and epoll, roughly 10% of CPU at most, not the TCP work; and
  on a real network the client's half of loopback isn't on our cores. A
  runtime switch (monoio / tokio-uring) for that. (b) Keys owned by one
  thread (Dragonfly's model): Dragonfly is slower than NameoKV in almost
  every case here (`-P 16` 32 B 4.5-6.5M vs 9.2-10.1M); the hop to the
  owner thread costs more than the shared cache lines. It would win only
  the one-hot-key case. Neither pays for itself now.
- Profile of `54c0298` (2026-12-12, `nameokv-dev-2026-12-12-231254`,
  GET/SET 1:10 `-P 16`, `-t 8 -c 25`), self time: `execute_command` 17%
  (with `execute_args`, `run_shared` and `dispatch` inlined; no single hot
  instruction, the biggest 0.5%), stripe unlock 7.5% + 3.8% (the `xchg`
  studied above), `Table::find` 5%, `Part::get` 3.8%, memcmp 2.9%, parsing
  ~4%, mimalloc ~6%; kernel send path ~27% inclusive (half of it loopback
  delivery to memtier). Item 2's pieces below would each take a percent or
  two of that; estimated 5-10% pipelined together, ~0 unpipelined.
- Item 2, still open: hot replies written straight to the output buffer
  (GET clones the value), one hash per key instead of three (stripe mask,
  stripe pick, table; ~1% at most with foldhash), name dispatch by index.

Ordered by expected gain for the effort:

1. **Shared cache lines written on every command** (pipelined scaling,
   small change). Every command does an atomic read-modify-write on the
   same word: the keyspace `RwLock`'s reader count (`Db::shared`, one
   per command in `run_shared`), and every write bumps `Persistence::dirty`
   (`persist.rs::record_write`). At 7M ops/s on 8 cores those lines bounce
   between cores constantly. Fixes: hold the shared guard across a read
   batch in `server.rs::run_commands` (drop it before any command that
   needs the keyspace exclusively, and every ~128 commands so a waiting
   writer gets in; the std `RwLock` keeps new readers out while a writer
   waits), or a per-thread sharded reader lock (per-shard counters padded
   to 128 B; the writer raises a flag and waits for every shard to drain).
   `dirty`: per-thread padded counters summed when read (autosave reads it
   once a second). Check with `perf c2c` before and after.
2. **Per-command allocations, copies and clock reads** (both modes,
   medium change; the bulk of `execute_args`, `memcmp`, malloc and `0x9fd`):
   - `normalize_relative_expiry` (`cmd/mod.rs`) calls `clock::unix_now()`
     (a `clock_gettime`) and uppercases the name for **every** command; it
     only matters for EXPIRE/PEXPIRE/SETEX/PSETEX/SET EX|PX/GETEX/... Gate
     it with a `command_flags` bit and read the clock only when converting.
   - Command names are uppercased into a new `Vec` in `execute` (and again
     after normalization); arguments are built as `Frame::Array` and then
     copied into `Vec<Vec<u8>>` (`into_args`): 1 + n allocations per
     command. Parse straight into argument ranges over the connection's
     input buffer (or a reused per-connection `Vec<Vec<u8>>` whose buffers
     are recycled), copy only what a command stores (SET's value). Look up
     the command once with `introspect::command_index` (case-insensitive,
     no allocation) and dispatch on that index (a table of function
     pointers or a `match` on the index) instead of the byte-string
     `match` in `dispatch` and `run_locked` (the memcmp chains).
   - Replies are built as `Frame`s and then encoded: GET clones the value
     (`string::get`: `Frame::Bulk(v.clone())`) only to copy it again into
     the output buffer. Let hot commands (GET, MGET, HGET, LRANGE, ...)
     write RESP straight into the output buffer (a reply writer passed to
     command code, or a `Frame` variant that borrows). Matters most for
     1 KB values.
   - The key is hashed twice: `stripe_of` and then the table lookup in
     `Part`. Compute once and pass it down (`Part::get_hashed` etc.).
   - `lock_stripes` allocates a `Vec` of guards for multi-key commands:
     use a fixed array or `SmallVec`.
   Expect 15-25% less CPU per command; helps pipelined throughput
   directly and unpipelined latency a little.
3. **Connection loop and runtime** (step (c) done 2026-12-09, see
   "Progress" above) (unpipelined and many connections;
   medium to large). `server.rs::serve_client` builds a 4-branch
   `tokio::select!` (socket read, inbox, kill `Notify`, idle sleep) and
   reads `live.timeout()` on every loop turn. Steps, measuring each:
   (a) poll only the socket in the hot path and check inbox/kill through a
   cheap flag that the sender sets and wakes the task with; (b) check
   `TCP_NODELAY` and buffer sizes (`READ_CHUNK`); (c) thread-per-core:
   one `current_thread` runtime per core, each with its own
   `SO_REUSEPORT` listener, pinned, so connections never move between
   threads and there is no work-stealing (what Dragonfly does). The
   striped keyspace is already shareable from any thread, so this is a
   runtime change only; blocking ops, pub/sub, CLIENT KILL and the
   background jobs must keep working across runtimes. (d) Later, maybe:
   io_uring (monoio / tokio-uring) to batch the read/send syscalls, which
   are ~35% of CPU. Estimated 2026-12-09 from the unpipelined profile
   (`nameokv-dev-2026-12-09-161021`, see "Structural options weighed"
   under Progress): at most ~10% of CPU, the syscall entries/exits and
   `epoll_wait` (7.2%); the TCP work inside `sendto` (62%, of which 37%
   is loopback delivery to the client that a real network puts on the
   client's machine) stays. Needs a runtime switch for the connection
   threads (monoio or tokio-uring instead of tokio's `current_thread`;
   `Notify`, timers, blocking wake-ups, pub/sub and CLIENT KILL across
   threads to port). Not worth it before the release; revisit if
   unpipelined throughput on a real network matters more than now. Note: on hizir part of the kernel time is netfilter on
   loopback (`nft_do_chain`, Docker's rules); it costs every server the
   same, don't optimize for it.
4. **Done 2026-12-12** (`f581380`): EXEC locks the union of its commands'
   and watched keys' stripes with the keyspace shared, AOF as one batch;
   WATCH/UNWATCH shared too. hizir, `-P 16`: 1.33M -> 5.80M (Dragonfly
   3.64M, Valkey io8 2.56M); unpipelined 1.00M -> 1.11M. docs/benchmarks.md
   "Transactions in parallel". Was: **MULTI/EXEC on the parallel path** (pipelined MULTI: 2.60M vs Valkey
   io8 3.06M). `EXEC` takes the keyspace exclusively. When every queued
   command runs on the shared path (`command_flags`), take the union of
   their stripe masks, lock them all up front (lowest first), check the
   WATCH versions while holding them (writers bump versions while holding
   their stripe, so the check is stable), run, release. Coordinate with
   task A: Lua on the shared path needs the same "lock a set of stripes,
   fall back to exclusive" machinery; build it once.
5. **AOF on the parallel path** (2026-12-08, before the stripes:
   `appendfsync everysec` SET 544k vs Valkey io8 882k, `-P 16` 752k vs
   2.01M; re-measure with `--workload aof`). `Aof::feed` takes one global
   mutex per write and encodes into one shared buffer. Per-stripe buffers
   keep the only order that matters (per key: a key is always in one
   stripe, and feeding happens under the stripe lock); each buffer carries
   its own `SELECT`. Exclusive commands (MULTI/EXEC, scripts, FLUSH*)
   flush all stripe buffers before writing theirs. Rewrite
   (`BGREWRITEAOF`) and the `always` group commit must keep working.
6. **More stripes for hot keys.** (Done 2026-12-09 for multi-key
   commands: 1024 stripes, see "Progress". The Gaussian-pattern check for
   single hot keys is still to do.) Was: 64 stripes; with a skewed key pattern
   two hot keys share a stripe more often (`Mutex::lock_contended` was
   1.3% even with uniform keys). Measure with memtier's Gaussian pattern
   (`--key-pattern=G:G`); if it shows contention try 256 or 1024 stripes
   (the `u64` mask in `lock_stripes`/`stripe_mask` then needs a sorted
   small list instead).
7. **Memory per string key** (10M keys, 32 B values: NameoKV 126 B/key,
   Valkey 81, Dragonfly 86, Redis 106; 2026-12-08). Today one key is a
   table entry of `Box<[u8]>` key (16 B) + `Entry` (`Value` 32 B,
   `expires_at` 8 B, `access` 4 B, padded) plus the slot array, plus two
   heap allocations (key bytes, value `Vec`) each rounded up by mimalloc;
   keys with a TTL are stored a second time in the expiry index
   (`Part::expiries`, a `BTreeSet<(Instant, Vec<u8>)>`). Options: key and
   small value in one allocation; `Value::Str` as a length-prefixed boxed
   slice or an inline small string (no capacity word); an expiry index
   that doesn't copy the key (timer wheel keyed by table index or hash,
   checked against the entry on expiry). Goal: at or below Redis (106),
   ideally near Valkey. This replaces the "Lower memory per key" item in
   "After MVP"; task B does the hashes.
   **Partly done 2026-12-15**: keys and string values up to 15 bytes
   inline (`9fd922c`, `0a2f430`), slot arrays grow 1.5x (`ab9c772`).
   Laptop, 2M keys, `used_memory`/key: 32 B values 122 -> 103 (Redis 94),
   8 B values 98 -> 71 (Redis 62). Still to do: RSS on hizir (the laptop
   uses the macOS malloc); the expiry index's key copy; `Entry` is 40 B
   (value 24, `expires_at` 8, `access` 4, padded): an expiry as a u32
   offset or kept only in the index would make it 32.
8. **Done 2026-12-12** (`0c900f4`): decoding thread + up to 8 insert
   workers by stripe, checksum on its own thread (slice-by-8). hizir
   startup workload: 9.77 s -> 1.45 s (Redis 7.94, Valkey 9.05, Dragonfly
   6.64). Not done (not needed now): presizing from `RESIZEDB`; `SAVE`
   done 2026-12-15 (`98ffad7`): stripes encoded and checksummed on up
   to 8 threads, CRCs combined; laptop 3.0 GB 18 s -> ~1.1 s (Redis 8.6
   19.5 s). To do: hizir numbers (startup workload now times SAVE) once
   the 24 h soak of `05ad180` ends (2026-12-15 ~21:45 UTC). BGSAVE's
   whole-keyspace clone under the lock: done 2026-12-15 (`656eb1a`),
   copy-on-write stripes (Arc per part, flag per stripe); laptop worst
   request during BGSAVE 3947 ms -> 19-248 ms. To check on hizir with the
   SAVE numbers: GET/SET quick run against `ed824ee` (the Arc adds a
   pointer hop per command) and the BGSAVE stall. Was: **Startup** (2.4 GB RDB, 20M keys: NameoKV 9.4 s, Dragonfly 6.4,
   Redis 7.3, Valkey 8.7). Decode in one thread and insert per stripe in
   parallel (the stripes make that natural), presize the tables from the
   RDB's `RESIZEDB` sizes, avoid per-key `Vec` growth.

## Next: comparative benchmark (planned 2026-12-08, first look done)

Status 2026-12-09: set up on hizir (`bench/compare/`, `fabfile.py`: `fab
bench-setup`, `bench-run`, `bench-status`, `bench-stop`, `bench-fetch`).
Pinned Redis 8.12.2, Valkey 9.2.1, Dragonfly v2.1, memtier 2.6.2. A short
run (1 × 15 s per case; `rate` at full length) is in `docs/benchmarks.md`
("Comparison"). Main finding: with pipelining NameoKV uses 1-1.5 of 8 cores
(the keyspace lock), unpipelined it reaches 70-90% of the multi-threaded
servers. The full run (whole matrix, 3 × 60 s, ~20 h) was stopped after
`rate` and is still to do; then replace the first-look numbers. Also left:
Pub/Sub fan-out (memtier has no subscriber mode), an SVG chart in
`render.py`. Found on the way: Redis 8.12 writes RDB 17, which NameoKV
(reads up to 13) refuses; worth supporting for migrations.

Goal: NameoKV, Redis, Valkey and Dragonfly on one of our machines, under the
same conditions, with the numbers and the scripts published in
`docs/benchmarks.md`. The local laptop numbers there (client and server
sharing a busy machine) are only a first look.

**Machine.** Candidate: hizir (AMD Ryzen AI Max+ 395, 16 cores / 32
threads, KVM host, not production; see the KB runbook
`runbooks/macos-vm-hizir.md`). Stop its VMs (the macOS VM) during runs.
Avoid the Proxmox hosts: proxmox2 runs ~57 CTs, so neighbours make the
numbers noisy. Confirm the machine with the user before installing
anything. Better still: two machines on one switch (client and server
apart), if one is free.

**How it gets installed.** Our rule: SSH is for inspection only, no manual
changes on servers. So the setup is a script in the repo
(`bench/compare/setup.sh`: download pinned versions, verify checksums,
install into `/opt/kvbench/<name>-<version>`, nothing system-wide), run by
the user or through a `fabfile.py` task if we add one. Decide which at the
start of the session. Uninstall script too.

**Versions** (pin and record the exact versions and commits):
- Redis 8.6.x (latest 8.x stable at the time), built from the release
  tarball or the official package.
- Valkey: latest stable (9.x at the time of writing), release tarball.
- Dragonfly: latest release binary (`dragonfly-x86_64` from GitHub
  releases).
- NameoKV: the static musl release binary from the release workflow
  artifact (the build we ship), plus the commit id.

**Same conditions.**
- Each server alone, one at a time, same port, bound to the private
  address, no password, persistence off (`save ""`, `appendonly no`;
  Dragonfly `--dbfilename=` empty), no `maxmemory`.
- Give every server the same cores with `taskset` (e.g. server on cores
  0-7, client on 8-15 of the other CCD; check `lscpu -e` for the CCD
  layout) and the same thread count:
  Redis/Valkey `io-threads 8` (and a second run with the default 1, the
  configuration most people use), Dragonfly `--proactor_threads=8`,
  NameoKV: tokio uses `available_parallelism()`, which follows the
  `taskset` mask on Linux; add a `threads` directive to NameoKV if that
  turns out not to hold.
- `cpupower frequency-set -g performance`; THP set to `madvise` (Redis
  warns about `always`); note SMT on/off; record kernel version.
- Fresh server process per workload, warm-up 10 s, run 60 s, 3 runs, report
  the median and the spread.

**Load generator.** `memtier_benchmark` (multi-threaded, fixed-rate mode,
HdrHistogram latencies) as the main tool; `redis-benchmark` for the simple
per-command table so it can be compared with the existing page. Client
threads and connections high enough that the client is never the
bottleneck (check client CPU < 80%).

**Workloads.**
1. GET/SET 10:1 and 1:1, value 32 B and 1 KB, 1M and 10M keys, pipeline 1
   and 16, 50 / 200 / 1000 connections.
2. Fixed-rate latency: at 50% and 80% of each server's own peak, report
   p50 / p99 / p99.9 / max (memtier `--rate-limiting`). This is the fairest
   latency comparison.
3. Data types: LPUSH+RPOP (queue), HSET/HGET, ZADD/ZRANGEBYSCORE, SADD/
   SISMEMBER, MSET 10 keys, a Lua `EVALSHA` doing INCR+EXPIRE (rate
   limiter).
4. Pub/Sub fan-out: 1 publisher, 1000 subscribers, messages/s delivered.
5. Memory: load 10M keys (32 B values) and 1M hashes of 10 fields; report
   `used_memory` and RSS per key.
6. Startup: time to load a 2-5 GB RDB (Redis, Valkey, NameoKV; Dragonfly
   reads RDB too, include it if it loads the same file).
7. With persistence: AOF `everysec` for Redis/Valkey/NameoKV (Dragonfly has
   no AOF; mark n/a), SET throughput and p99.
8. Multi-key and transactions: MULTI/EXEC of 5 commands, where Dragonfly's
   and NameoKV's multi-threading costs the most.

**Output.** `bench/compare/` in the repo: `setup.sh`, `run.sh` (one
workload per invocation, CSV out), `render.py` (CSV to Markdown tables and
an SVG chart), raw CSVs committed under `bench/compare/results/<date>/`.
A "Comparison" section in `docs/benchmarks.md` with machine, versions,
configs and every command line, so anyone can rerun it. Report losses as
plainly as wins.

## Next releases (decided 2026-12-15)

How it was decided: every Redis/Valkey we run was surveyed (`INFO commandstats`,
config, clients; 2026-12-15). Everything our own projects call is already
supported, so the fleet moved to NameoKV without new features (RELEASE_TODO.md
item 4). Outside users have asked for nothing yet (no issues, the Show HN
thread is quiet), so the order below is "what blocks the next team trying
NameoKV on an existing setup", plus the two non-project servers of ours
that still can't move.

**v0.1.1: released 2026-12-15** from branch `release-0.1.1`, not from
`main`: `05ad180` (Lua number precision and `*SCAN` COUNT fixes, EXEC on the
shared path, parallel RDB load) plus the `EXPIRE` options (`ab8792b`) and the
line break fix (`4c67cae`). Tagged on the user's word at 18.8 h of the
24-hour soak of `05ad180` (release run 49397797325), which then **passed**
(2026-12-15 21:44 UTC, 617M operations, RSS -1.6%, AOF and RDB restarts
intact; hizir `/opt/kvbench/logs/soak-2026-12-14-214420.log`). Every project of
ours and neo2's rspamd run 0.1.1 since 2026-12-15 (checked on the running
processes 2026-12-16). Left: emailengine. Everything else in `[Unreleased]` has had no
soak yet.

**v0.1.2** (scope set 2026-12-16; from `main`): everything that waited in
`[Unreleased]` for 0.2.0, plus keyspace notifications. It is what the
machines that can't move yet need, so it doesn't wait for field TTLs.

- [x] Unix socket listener (`unixsocket`, `unixsocketperm`), 2026-12-15.
  Rocky 10's stock `valkey.conf` (valkey 8.1.12-1.el10_3) starts
  unchanged; `port 0` serves the socket only.
- [x] Newer RDB files: RDB 12-17 and `VALKEY080`/`VALKEY081`, 2026-12-15.
- [x] Memory per string key: inline keys and small values, 1.5x slot
  growth, 2026-12-15 (laptop 122 -> 103 bytes, Redis 94).
- [x] Parallel `SAVE`, copy-on-write `BGSAVE`, flat combining on hot keys.
- [x] Keyspace notifications (`notify-keyspace-events`), 2026-12-16:
  every class of Redis 8.6, events and their order compared with it
  (`scripts/diff_events.py`, `compat/diff/events.txt`, 0 differences).
  No measurable cost while off (laptop, one server thread).
- [x] `scripts/rdb_compat.py` against real Redis 8.12 and Valkey 9.0/9.2,
  2026-12-16 (`--docker redis:8.12`, `valkey/valkey:9.0`, `:9.2`): every
  key the same from the file and by `RESTORE`. By hand with 8.12: template
  hashes, sets that had member TTLs and IDMP streams load; arrays, live
  member TTLs and `XNACK`ed entries are refused naming the key. Its bundled
  modules don't matter while unused; JSON, Bloom, time series, vector set
  and search data are refused naming the module.
- [x] Fuzzing, 2026-12-16: the weekly run of 2026-12-13 had failed unseen
  (`rdb`, memory: a file naming database 14456). Fixed, as was the `resp`
  target's own check, outdated since line breaks became spaces. The fix is
  newer than the soaked build.
- [x] Found by the runs of 2026-12-16 (`c0b8950`): the saved file was
  unreadable after `XREADGROUP` with an empty consumer name (`rdb` target),
  and a push right after a blocked client's disconnect was lost (RPC soak,
  a 30 s timeout). Both fixed with tests that fail on the old code; both
  are in 0.1.1. The soak job's RSS limit failed too (222 -> 338 MB,
  `used_memory` -2.5%): it ran a glibc build; it runs the musl one now.
- [x] Full `Fuzz and soak` run on that code (`ee29251`, run 49885070133,
  2026-12-16): **passed**. 90 minutes per target: `resp` 7.0M inputs,
  `rdb` 4.5M, `aof` 0.24M. One-hour soak of the musl build: 95 RQ waves,
  956,351 RPC calls, RSS 209 -> 225 MB (up and down, no climb),
  `used_memory` +0.9%.
- [x] `unixsocketgroup` (Valkey; commented out in the stock file): slipped
  to 0.1.3, done 2026-12-18.
- [x] Speed against 0.1.1, on the laptop only (`redis-benchmark -P 16`,
  2026-12-17): strings and lists level, `SADD`/`HSET`/`ZADD` 1.8-2x,
  `used_memory` after the run -8%. Not done on hizir: RSS, and
  `notify-keyspace-events KEA` with a subscriber.
- [x] 24-hour soak on hizir, with RQ (`scripts/soak_rq.py`), RPC over
  lists (`scripts/soak_rpc.py`) and notifications on: `ee29251` (release
  run 49889846315, `/opt/kvbench/logs/soak-2026-12-16-195737.log`) ran
  **11.3 hours**: 295M operations, 74 RQ waves (1.6M jobs), 11.1M RPC
  calls, RSS flat at 330-370 MB. It ended early on a bug of RQ 2.1.0, not
  ours: a finished job stays among the started ones when a dependent is
  added between the worker's `WATCH` and `EXEC` (the same on Redis 8.6.2;
  the job itself ran once). `soak_rq.py` knows it now. Released on the
  user's word without a full 24 hours; the AOF and RDB restarts at the end
  of a soak were only covered by the one-hour run.
- [x] Every project of ours and neo2's rspamd on 0.1.2, 2026-12-17
  (`db66d79`, release run 50054683641; checked on the running processes).
- [x] `v0.1.2` released 2026-12-17 13:18 UTC (third attempt: GitHub had no
  macOS runner for the first two), image on ghcr.io, Homebrew tap updated.
- [ ] After it: glitchtip off Valkey 9 (RDB 80; immich was deleted
  2026-12-30). (ownCloud on
  hizir: dropped 2026-12-18, the user's call.)

**v0.1.3** (scope set 2026-12-18; from `main`): what 0.1.2 left open and
what the last servers of ours turn up, plus the small commands that
need no new data structure. No format changes, so it can follow 0.1.2
within days.

1. [x] `unixsocketgroup` (Valkey 8.1+), 2026-12-18: the socket file goes
   to the group (name, or a number) right after binding; an unknown group
   stops startup before the file is made. `CONFIG GET`/`REWRITE` know it.
2. [ ] → later. immich is gone (deleted 2026-12-30); only glitchtip is left.
   The last third-party servers onto NameoKV, each a separate move
   with a way back: glitchtip and immich (`valkey/valkey:9`, RDB 80).
   Whatever they need that we lack is fixed in this release. (hizir's
   ownCloud redis: dropped 2026-12-18, the user's call.)
3. [x] Small missing string commands, 2026-12-18: `LCS`, `DIGEST` (XXH3,
   the `xxhash-rust` crate), `DELEX`, `MSETEX`, and `SET`'s `IFEQ`/
   `IFNE`/`IFDEQ`/`IFDNE`, which 8.4 added too. `compat/diff/strings.txt`
   (0 differences with Redis 8.6.2, RESP2 and RESP3) and new cases in
   `events.txt` (0). Found on the way and fixed: `SET` refused a repeated
   expiry option and checked its number before the other options; the
   AOF form (`EX`/`PX` made `PXAT` before running) had hidden that a
   mix of `PX` and `EX` is a syntax error. Not done: deadlines past
   about the year 2600 are capped (`PXAT 99999999999999`), as before.
4. [x] What 0.1.2 didn't measure on hizir, 2026-12-18 (`docs/benchmarks.md`,
   "0.1.2 on hizir"): RSS per 32 B string key 126 -> 106 bytes (Redis
   107, Valkey 81), the other types -16 to -25 bytes. New `notify`
   workload: `KEA` with an expiry-only subscriber costs 2% pipelined
   (Redis 9%, Valkey 11%); with a subscriber to every event -20%, still
   1.6x Redis without notifications. At an equal 2.5M ops/s every
   subscriber stays, NameoKV's p99 lowest. A subscriber that reads slower
   than events come is dropped at 32 MB, as in Redis.
5. [x] A full 24-hour soak (RQ, RPC, notifications) with the AOF and RDB
   restarts at its end; 0.1.2 was released after 11.3 hours. **Passed**
   2026-12-19: `fb3d502` (release run 50213858585, hizir
   `/opt/kvbench/logs/soak-2026-12-18-030602.log`), 24 h, 616M operations,
   159 RQ waves (each job ran once; 1,000 left waiting for the restarts),
   7,411 RPC rounds (23.5M calls), 55.7M expired events received. RSS
   flat at 335-375 MB after warm-up, `used_memory` 60-83 MB; no errors in
   the log. Restarts from the AOF and from the RDB: control keys and the
   waiting RQ jobs intact.
6. [x] Done on 0.3.0, 2027-01-02 (see there). A week of watching the fleet on 0.1.2 (`INFO`, `SLOWLOG`, memory,
   application errors), RELEASE_TODO.md item 4; findings fixed here.
7. [x] The README's "Status: v0.1, young software" note removed,
   2026-12-18, the user's call.
8. [x] Released 2026-12-19 on the user's word ("tüm sunucuları 0.1.3'e
   taşı"), after the soak and before items 2 and 6, which move to 0.1.4.
   Server code is that of the soaked `fb3d502`. `v0.1.3` on `c68d568`
   (release run 50467445215), image `ghcr.io/nameocean/nameokv:0.1.3`,
   Homebrew tap updated (`fab homebrew`).
9. [x] Every project of ours and neo2's rspamd on 0.1.3, 2026-12-19
   08:50-09:05 UTC (`fab dist --run-id 50467445215`, `fab setup-redis`
   in each, nameocean-fwd `fab deploy` + `fab smoke`): `nameokv_git_sha1`
   `c68d5686` everywhere, keys without a TTL the same before and after in
   every kept database, RQ workers back, sites 200.

**v0.1.4** (from `main`): 0.1.3's items 2 and 6. glitchtip and immich
onto NameoKV (`valkey/valkey:9`, RDB 80), and a week of watching the
fleet on 0.1.3, with what both turn up fixed here.

**v0.2.0: hash field TTLs.** Scope done 2026-12-19, tagged 2026-12-24
(item 5).
1. [x] Hash field TTLs (`300fe1a`): `HEXPIRE`, `HPEXPIRE`, `HEXPIREAT`,
   `HPEXPIREAT`, `HTTL`, `HPTTL`, `HEXPIRETIME`, `HPEXPIRETIME`,
   `HPERSIST`, `HSETEX`/`HGETEX` deadlines; lazy and background expiry
   (`hexpired`, `del` for an emptied hash); `INFO` `subexpiry` and
   `expired_subkeys`. RDB types 22-25 and Valkey 9 hashes load live TTLs.
   Decided: a snapshot (or `DUMP`) holding field TTLs is written as RDB
   12 (types 24/25), which Redis 7.4+ reads; without them it stays RDB 11
   for 7.2. `compat/diff/hashttl.txt`, events and `scripts/rdb_compat.py`
   against Redis 8.6.2: 0 differences, both ways.
2. [x] Memory per key, part 2 (`12b0909`): the expiry index keeps 8 bytes
   a key (deadline ms + top 24 bits of the key's hash; the key is found
   again through the table's slots) instead of a copy of the key. Laptop
   2M keys of 32 B with `EX`: 193.5 -> 123.0 B/key `used_memory` (Redis
   8.6 108.1); without TTL unchanged (103.5; Redis 94.1). Not done:
   `Entry` 40 -> 32 B (one u64 for a ms deadline and a 24-bit access
   stamp, as Redis does): deadlines past ~34 years from startup would need
   a side table and every `expires_at()` caller would move to a `Part`
   API; not worth it in this release. hizir RSS: see item 4.
3. [x] `SORT`/`SORT_RO` (`0829add`) and every `GEO*` command
   (`c18303b`), ported from upstream (geohash, search boxes, order of
   unsorted replies, distances). On the way: doubles in replies now go
   through a port of upstream's `d2string`/fpconv (Grisu2), e.g. `1e-7`
   and `1.5e+300` instead of long decimals; 400k random doubles and 2.3k
   random GEO commands identical to Redis 8.6. Decoded latitudes depend
   on FMA contraction, which upstream gets from the compiler on aarch64
   and not on x86-64; NameoKV does the same per architecture.
4. [x] Before the tag:
   - [x] hizir `memory` workload, 2026-12-19 (strings with `EX` added;
     docs/benchmarks.md "0.2 on hizir"): RSS per key with `EX` 215 -> 128
     (Redis 126, Valkey 113); every other row unchanged.
   - [x] 24-hour soak on hizir of `12b0909` (release run 50471806509):
     **passed** 2026-12-20, 623M operations, RSS +9.9%, `used_memory`
     -0.3%, AOF and RDB restarts intact. But `main` has since taken the
     upgrade without downtime and the dispatch work, so it doesn't cover
     what gets tagged.
   - [x] `Fuzz and soak` runs 50471803374 and 50607096851: the `rdb`
     target crashed on field deadlines past 2^48 - 1 ms (loaded, then
     written as an RDB that didn't read back); fixed in `5ae2c77`. The
     4-hour CI soak of the first run failed its RSS check (+23.7%,
     `used_memory` -4.3%); the second run's soak passed.
   - [x] On `5ae2c77`: both soaks **failed** the RSS check, nothing
     else. hizir 24 h (release run 50692825969,
     `soak-2026-12-20-231551.log`): 620M operations, RSS +12.0%,
     `used_memory` +2.1%, keys +0.3%, AOF and RDB restarts intact. CI 4 h
     (run 50692830065, all three fuzz targets passed): RSS +11.1%,
     `used_memory` -0.6%. Not tagged (the user: "Tag after the soak",
     then "Investigate first").
   - [x] RSS growth, looked into 2026-12-22. The check compares the single
     highest sample of the first and last quarter. Shuffling a run's own
     samples (no trend left) still exceeds 10% in 10-28% of tries, in
     every run, 0.1.3's included. By median, hizir 24 h: `fb3d502` +0.4%,
     `12b0909` +0.4%, `5ae2c77` +5.3% (chance alone gives about +-3%).
     So a small rise in `5ae2c77` is real, but its level (316 -> 332 MB)
     stays below `fb3d502`'s (~345 MB): perhaps only a slower warm-up,
     not shown yet. The reused argument buffers (`f37ea82`) are capped at
     64 KiB a connection and count in `used_memory`: not the cause.
     A 48-hour hizir soak of the same binary (release run 50692825969)
     decides. Set before it ran: it has levelled off if the median RSS of
     the last 12 hours is within 3% of the 12 hours before, and is at most
     360 MB; otherwise there is a creep to find before the tag.
     `soak.py` now checks RSS by the median (the user: "Use medians").
     The 48-hour run started with the old script, so its own verdict still
     goes by the peak; judge it by the criteria above.
     **Passed** 2026-12-24 (`soak-2026-12-22-110911.log`): 48 h, 1.24G
     operations, 162 RQ waves, 14,822 RPC rounds (47.0M calls), 104.6M
     expired events, AOF and RDB restarts intact. Median RSS by 12 hours:
     320.2, 322.8, 345.9, 345.1 MB (last against the one before: -0.2%).
     The old script's own checks passed too.
5. [x] `v0.2.0` on `abd36fb` (release run 51573238706), 2026-12-24, on the
   user's word ("soak bitince 0.2.0'ı yayınla"). The server code is that
   of the soaked `5ae2c77`, with the version changed.
6. [x] Every server of ours and neo2's rspamd on 0.2.0, 2026-12-24
   11:26-11:35 UTC (`fab dist --run-id 51573238706`, `fab setup-redis` in
   each, nameocean-fwd `fab deploy` + `fab smoke`): `nameokv_git_sha1`
   `abd36fb9` everywhere, keys without a TTL the same before and after in
   every kept database, RQ workers back, sites 200. A 0.1.3 process can't
   hand over (`SIGUSR2` stops it), so it took one last short restart each;
   the units are now `Type=notify` with `ExecReload`.

**The next version's rollout: without downtime.** With 0.2.0 running
everywhere, `fab setup-redis` and nameocean-fwd's `fab deploy` upgrade by
`systemctl reload`. First time in production, so: start with one cache-only
server, and check that systemd counted no restart (`NRestarts`,
`ActiveEnterTimestamp` unchanged, a new `MainPID`), that open connections
stayed (`CLIENT LIST`, RQ workers not reconnecting) and that the cache-only
server kept its keys; then the rest, neo last.

**v0.3.0: exposed to a network.** Scope done 2026-12-25 (`41e19e7`), tagged
2026-12-28 (item 5).
1. [x] ACL users (`acl.rs`, `cmd/acl.rs`), 0 differences to Redis 8.6.2 in
   `compat/diff/acl.txt` (`DRYRUN` of `SORT ... GET` is stricter here:
   it says what the command itself would).
2. [x] TLS (`tls.rs`, rustls with aws-lc-rs: ring has no post-quantum
   key exchange and rustls deprecates it).
3. [x] `XREADGROUP` with a group called `streams` (dropped the connection,
   seen in 0.2.0).
4. [x] The 48-hour soak on hizir of `41e19e7` (release run 51804710840),
   with two workers over TLS as an ACL user and an upgrade in place every
   12 hours. **Passed** 2026-12-27 (`soak-2026-12-25-155430.log`): 1.38G
   operations, 162 RQ waves, 14,821 RPC rounds, 4 upgrades (0.33-0.46 s), 8
   TLS connections lost, all in upgrades, AOF and RDB restarts intact.
   `used_memory` +0.1%. RSS differs by process, without a creep:
   2-hour medians level off near 440 MB in the second one, 385 and 365 in
   the next two (0.2.0's soak, two workers fewer: 320-350).
   - [x] Found by CI, not by the soak: a connection killed (`ACL DELUSER`,
     `CLIENT KILL`) while a command came in could run that command first,
     after the kill was answered. In 0.2.0 too (`CLIENT KILL`). Fixed after
     the soak: the released code is the soaked one plus this check.
5. [x] `v0.3.0` on `aaca6af` (release run 52286611427), 2026-12-28, on the
   user's word ("Yayımla"). Homebrew formula updated.
6. [x] The rollout above, by `systemctl reload`, 2026-12-28 17:18-17:30 UTC:
   techsciverse first, then the rest. All 18 servers have a new `MainPID`
   with `NRestarts` 0 and `ActiveEnterTimestamp` unchanged, keys and open
   connections carried over, no failed probe. New connections waited up to
   3.1 s on tto (1.1 GB), 0.9 s at 879,000 keys, 0.22 s or less elsewhere.

**After v0.3.0, for the next version** (unreleased):
- [x] Upgrades carry the Lua script cache over (the rollout showed one
  `NOSCRIPT`, rspamd on neo2). The new process says in `Ready` that it takes
  scripts, so upgrades from and to 0.3.0 work as before, without them
  (tried with the real binaries both ways, 2026-12-28).
- [x] `CLIENT UNPAUSE` can't lift an upgrade's write pause any more.
- [x] 48-hour soak on hizir of `afd4d16` (release run 52521669430), an
  upgrade in place every 6 hours, each checked for the script cache too
  (new in `scripts/soak.py`; 0.3.0 fails that check). **Passed** 2026-12-31
  (`soak-2026-12-29-123915.log`): 1.33G operations, 162 RQ waves, 14,810 RPC
  rounds, 8 upgrades (0.30-0.46 s), 179 cached scripts came along, 18 TLS
  connections lost, all in upgrades, AOF and RDB restarts intact. RSS medians
  by 6 hours 328-365 MB, no climb.
- [x] The fleet on 0.3.0, looked at 2027-01-02 (4.8 days): 18 servers, no
  restart, no error in the journals, no failed snapshot. Three things looked
  wrong: two were not the server (smallvoyage-b's 2.7M evictions are its
  app's 7,270 picture keys per cache generation; one `ERR` per connection is
  redis-py trying `CLIENT MAINT_NOTIFICATIONS`, which Redis refuses too).
  The third was: commands inside `EXEC` and scripts weren't in
  `INFO commandstats`. Fixed 2027-01-02, compared with Redis 8.6.2, with
  what turned up on the way: `redis.error_reply`'s `ERR`, and a dropped
  connection with `slowlog-log-slower-than 0`.
- [x] What counting costs, on hizir 2027-01-02 (one pipelining connection,
  5 runs each, `afd4d16` against `9e7ab9e`): `SET`s in `EXEC` 3.67 -> 3.42M/s
  (-7%), a script with 4 calls 310 -> 296k/s (-4%). Commands outside both
  always paid it. Kept.
- [ ] 48-hour soak of `9e7ab9e` (release run 53304096908), an upgrade in
  place every 6 hours, before the tag (`afd4d16`'s doesn't cover the
  counting). Started 2027-01-02 (`soak-2027-01-02-133608.log`).
- [ ] Not explained: one 292 ms `GET` of a small key on tto-b, 2026-12-31
  21:25:57 UTC, during a background save (1.35 GB, 1,039 ms); and `GET`s of
  ipaddress.world's 7 MB value that took up to 259 ms (29 ms when tried).

Not done, on purpose: `tls-auth-clients-user`, encrypted keys, TLS for
replication (comes with v0.4.0), handing TLS connections over in an upgrade.

**v0.4.0: replication.** `REPLICAOF` from Redis/Valkey first (a migration
without downtime), then replicas of our own.

**Later:** client-side caching, sharded pub/sub, cluster. apt/dnf packages
wait for the operator's decisions in the KB (`designs/nameokv-packages.md`)
and don't depend on a version.

## After MVP

Roughly in order of how many users each one unblocks. Every item follows the
MVP rules: unit tests, TCP test, RDB/AOF round trip, interop against the
reference server, `docs/commands.md` regenerated.

- **apt and dnf packages** (decided 2026-12-12, not started): `.deb`/`.rpm`
  built with nfpm from the static release tarballs by a new
  `packages.yml` (also backfills v0.1.0), published as signed repositories
  at `https://pkg.nameocean.net` (GitHub Pages of a new `NameOcean/packages`
  repo). The full plan, the operator's decisions to get first (hosting,
  signing key, dispatch token) and the checklist are in the KB:
  `designs/nameokv-packages.md`.

- **Streams** (biggest gap; BullMQ needs them; 19 commands). Store a stream
  as a radix tree / B-tree of chunks keyed by the master ID, each chunk a
  packed run of entries (delta-encoded IDs and fields), plus last ID,
  entries-added, max-deleted ID and consumer groups (group: last-delivered
  ID, PEL as a B-tree by ID, consumers with their own PELs). Commands:
  `XADD` (`NOMKSTREAM`, `MAXLEN`/`MINID` with `~`, `LIMIT`, explicit and
  `*`/`ms-*` IDs), `XRANGE`, `XREVRANGE`, `XLEN`, `XDEL`, `XTRIM`, `XREAD`
  (`BLOCK`, `$`, `+`), `XGROUP` (`CREATE … MKSTREAM ENTRIESREAD`,
  `SETID`, `DESTROY`, `CREATECONSUMER`, `DELCONSUMER`), `XREADGROUP`
  (`>`, `NOACK`, `BLOCK`), `XACK`, `XPENDING`, `XCLAIM`, `XAUTOCLAIM`,
  `XINFO STREAM|GROUPS|CONSUMERS`, `XSETID`, and the 8.2 `XACKDEL`/
  `XDELEX`. Blocking `XREAD`/`XREADGROUP` go through `block.rs` like
  `BLPOP`. RDB: read types 15/19/21, write type 19 (`STREAM_LISTPACKS_2`,
  loadable by 7.0+ and inside RDB 11); `DUMP`/`RESTORE`. AOF rewrite emits
  `XADD` runs, `XSETID`, `XGROUP CREATE`, `XCLAIM` for PEL entries. Then the
  BullMQ compat suite becomes required in CI.
  **Done 2026-12-09** except the Redis 8.2-8.6 additions (`XACKDEL`,
  `XDELEX`, `KEEPREF`/`DELREF`/`ACKED`, `XREADGROUP CLAIM`, IDMP): entries
  in a `BTreeMap` with the upstream node boundaries kept beside it (for
  `~` trimming and `radix-tree-*`), groups and PELs as `BTreeMap`s. Group
  reads log their effects (`XCLAIM … FORCE JUSTID`, `XGROUP SETID`) the
  way upstream propagates them; AOF rewrite goes through the RDB preamble.
  Checked with `compat/diff/streams.txt` and `compat/diff/groups.txt`
  against Redis 8.6.2 (0 differences).
- **Hash field TTLs**: per-field expiry in hashes (a side map field->ms plus
  a min-heap or sorted index per key for active expiry; keys with any
  field TTL tracked in a per-db set). `HEXPIRE`, `HPEXPIRE`, `HEXPIREAT`,
  `HPEXPIREAT`, `HTTL`, `HPTTL`, `HEXPIRETIME`, `HPEXPIRETIME`,
  `HPERSIST` (with `NX`/`XX`/`GT`/`LT`), `HSETEX`/`HGETEX` with `EX`/`PX`/
  `EXAT`/`PXAT`/`KEEPTTL`; `INFO keyspace` `subexpiry=`. RDB types 22-25
  (read; write 24/25 needs RDB 12 — decide whether to write a newer RDB
  version when field TTLs exist). AOF logs `HPEXPIREAT` with absolute times.
- **Client-side caching** (`CLIENT TRACKING`): a tracking table key ->
  client ids (bounded by `tracking-table-max-keys`, evicting with an
  invalidation), default mode, `BCAST` with `PREFIX`, `OPTIN`/`OPTOUT` with
  `CLIENT CACHING`, `NOLOOP`, `REDIRECT` (RESP2 clients receive on a
  `__redis__:invalidate` subscription), `CLIENT GETREDIR`,
  `CLIENT TRACKINGINFO`; RESP3 `>invalidate` pushes (the push framing
  exists since RESP3). Invalidate on every write, expiry, eviction and
  `FLUSHDB`. node-redis and Lettuce have client caches to test with.
- **TLS**: rustls; `tls-port`, `tls-cert-file`, `tls-key-file`,
  `tls-ca-cert-file`, `tls-auth-clients`, `tls-protocols`,
  `tls-ciphersuites`; reload on `CONFIG SET tls-*`. **Done 2026-12-25.**
- ~~**Keyspace notifications**~~: done 2026-12-16 (v0.1.2 above).
- **ACL users**: users with sha256 passwords, `on`/`off`, command
  permissions by category (`cmd/meta.rs` already carries ACL categories),
  key patterns (`~`, `%R~`, `%W~`), channel patterns (`&`), selectors;
  `ACL SETUSER/GETUSER/DELUSER/LIST/USERS/WHOAMI/CAT/LOG/SAVE/LOAD/
  GENPASS/DRYRUN`, `aclfile`, `user` directives, `AUTH <user> <pass>`.
  **Done 2026-12-25.**
- **Replication** (PSYNC2-compatible): `REPLICAOF`, full sync (send an RDB,
  then the command stream), replication backlog with replid/offset for
  partial resync, `REPLCONF ACK`, a real `WAIT`, read-only replicas, `ROLE`,
  `INFO replication`. Both directions with the reference server: NameoKV
  as a replica of Redis/Valkey is a zero-downtime migration path.
- **Thread-per-core sharded keyspace**: partly done 2026-12-09 as a
  striped keyspace with a shared/exclusive lock (see "Next: performance");
  thread-per-core runtimes are item 3 of task C there.
- **Lower memory per key**: moved to "Next: performance" (task B for
  hashes, task C item 7 for strings).
- **Missing single commands**: `SORT`/`SORT_RO`, `LCS`, `MSETEX`,
  `DELEX`, `DIGEST`, `GEO*` (on sorted sets with geohash scores, so
  mostly arithmetic), `FUNCTION`/`FCALL`/`FCALL_RO` (and RDB function
  aux), `MONITOR`, `LATENCY`, `SHUTDOWN NOW|FORCE|ABORT`, `SCRIPT DEBUG`
  (probably never), vector sets (`V*`).
- **Sharded pub/sub**: `SPUBLISH`/`SSUBSCRIBE`/`SUNSUBSCRIBE`,
  `PUBSUB SHARDCHANNELS|SHARDNUMSUB`; in standalone mode a separate
  channel namespace, cheap once cluster mode exists.
- **Cluster mode**: hash slots, `CLUSTER SLOTS|SHARDS|NODES|INFO|MEET|
  ADDSLOTS|…`, `MOVED`/`ASK` redirects, cluster bus gossip, `ASKING`,
  `READONLY`, `MIGRATE`/`RESTORE-ASKING`. Last; needs replication first.

### Loose ends from the MVP

- Tag and publish v0.1.0 (release workflow is ready and dry-run tested;
  waiting for the user's go-ahead; the repo is private, so the release and
  the ghcr.io image are private too until launch).
- The macOS release job twice wasn't picked up by GitHub (macOS arm64
  runner capacity, 2026-12-08); it passed once. If it keeps happening,
  rerun with `gh run rerun --failed` or move to `macos-15` explicitly.
- 24-hour soak on our own machine (GitHub-hosted jobs stop at 6 hours).
- ~~Growth-latency maximum~~ Done 2026-12-13: not the server.
  `bench/compare/grow-probe.py` times every request: 4M SETs on hizir gave
  NameoKV 16-18 over 0.5 ms (max 1.2-1.4 ms, 0.1.0 and `0c900f4` alike),
  Redis 333 (~1 ms every 100 ms, max 2.2). redis-benchmark's single max
  for the same 0.1.0 build that day: 5.1, 1.8, 1.8 ms, so the earlier
  3-13 ms were the client/machine. Old note: remeasured on hizir 2026-12-11 (`fab bench-grow`,
  `58ea6fb`): p50 0.015 / p99 0.023 ms like Redis and Valkey, but the
  slowest single SET while growing to 4M keys was 9.9, 13.4, 3.8 and
  2.8 ms (Redis 1.9-2.8, Valkey 1.6-2.8). Find the cause: count requests
  over 1 ms and when they happen (stripe array growth? mimalloc returning
  or committing pages? a table resize step that does more than a few
  slots?), e.g. with `perf trace`/`bpftrace` on the server while it runs.
