# NameoKV

**A fast, memory-safe, Redis-protocol-compatible key-value server written in Rust — by [NameOcean](https://github.com/nameocean).**

NameoKV speaks RESP, so existing clients (`redis-cli`, `redis-py`, `ioredis`, `go-redis`, …) work without changes.
It is a clean-room implementation: written from the protocol and documented command behavior, not ported from any existing codebase.

## Why

- **Memory safety:** no use-after-free or buffer overflows in the hot path.
- **Multi-core:** clients are served thread-per-core and each database is split into 1024 independently locked stripes, so commands on different keys run in parallel instead of in one event loop.
- **Truly open source:** BSD-3-Clause, forever. NameOcean builds and sponsors it as part of giving back to open source.

## Performance

A cache load (GET:SET 10:1, 32 B values, 1M keys) from 200 connections,
each server alone on the same 8 cores, 3 runs of 30 s, median
(2026-12-20, NameoKV 0.1.3; [full results and method](docs/benchmarks.md)):

| | Requests/s | p99 | 16 pipelined | p99 |
|---|---:|---:|---:|---:|
| **NameoKV** | **1.16M** | **0.27 ms** | 7.24M | **0.61 ms** |
| Valkey, 8 I/O threads | 1.06M | 0.28 ms | 3.77M | 1.37 ms |
| Redis, 8 I/O threads | 1.01M | 0.38 ms | 3.58M | 1.07 ms |
| Garnet | 861k | 0.76 ms | **7.41M** | 1.34 ms |
| PikiwiDB | 743k | 0.97 ms | 1.79M | 2.65 ms |
| SableDB | 706k | 0.39 ms | 1.59M | 3.66 ms |
| Apache Kvrocks | 694k | 0.57 ms | 2.01M | 2.78 ms |
| KeyDB | 285k | 12.03 ms | 1.75M | 3.77 ms |
| Valkey, default (one thread) | 167k | 2.29 ms | 1.62M | 3.87 ms |
| Redis, default (one thread) | 157k | 2.43 ms | 1.38M | 4.54 ms |

NameoKV serves the most requests one at a time and has the lowest tail
latency in both columns; pipelined, Garnet is 2% ahead (within its own
run-to-run spread) at twice the p99. The disk-backed servers (PikiwiDB,
SableDB, Kvrocks) ran with their RocksDB on tmpfs, their fastest setting.
Against Dragonfly (full run of 2026-12-09) NameoKV was 7% ahead
unpipelined and 1.4x pipelined, and lists used as queues (LPUSH+RPOP) rank
like the cache load.

Below peak load every server answers in 0.2-0.3 ms (p99), so a lightly
loaded cache won't feel faster; one NameoKV server carries more and keeps
its tail latency lower with many connections. It is behind in memory per
string key (~20% more than Redis in 0.1.0, ~10% since short keys and
values are stored inline, in 0.1.2). One hot key with pipelining, behind
in 0.1.0, is level with or ahead of Redis with I/O threads since commands
queue for whoever holds the key (0.1.2; see docs/benchmarks.md).

## Documentation

- [Command compatibility](docs/commands.md): every command, supported, partial or missing
- [Migrating to NameoKV](docs/migration.md): moving an RDB, an AOF or live keys across, and back
- [Configuration reference](docs/configuration.md): every directive, defaults, `CONFIG SET`
- [Benchmarks](docs/benchmarks.md): throughput, latency and memory against Redis, Valkey and Dragonfly
- [Changelog](CHANGELOG.md)

## Install

Each release on GitHub carries static Linux binaries (x86_64 and aarch64,
musl and mimalloc, no dependencies) and macOS binaries (Apple Silicon and
Intel), with `SHA256SUMS`:

```bash
curl -LO https://github.com/nameocean/nameokv/releases/download/v0.2.0/nameokv-0.2.0-x86_64-unknown-linux-musl.tar.gz
tar xzf nameokv-0.2.0-x86_64-unknown-linux-musl.tar.gz
./nameokv-0.2.0-x86_64-unknown-linux-musl/nameokv-server --version
```

**Homebrew** (macOS and Linux; Homebrew 7 asks you to trust a tap's formula
once; config in `$(brew --prefix)/etc/nameokv.conf`, data in
`$(brew --prefix)/var/db/nameokv`):

```bash
brew trust --formula nameocean/tap/nameokv
brew install nameocean/tap/nameokv
brew services start nameokv
```

**Container image** (distroless, non-root, data in `/data`; flags after the
image name are passed to the server):

```bash
docker run -d -p 6379:6379 -v nameokv:/data ghcr.io/nameocean/nameokv --requirepass change-me
```

The image's config (`packaging/docker.conf`) listens on every interface with
protected mode off, so set a password or keep the port private. Build it
yourself with `docker build -t nameokv .`.

**systemd** (the unit runs as a dynamic user with its data in
`/var/lib/nameokv`; RDB and AOF on, listening on localhost):

```bash
sudo install -m 755 nameokv-server /usr/local/bin/
sudo install -Dm 644 packaging/nameokv.conf /etc/nameokv/nameokv.conf
sudo install -m 644 packaging/nameokv.service /etc/systemd/system/
sudo systemctl daemon-reload && sudo systemctl enable --now nameokv
```

To upgrade, install the new binary and run `sudo systemctl reload nameokv`:
it takes over the sockets, the data and the open connections, with no
downtime ([docs/upgrades.md](docs/upgrades.md)).

**From source** with Cargo (Rust 1.85 or newer):

```bash
cargo install --locked --git https://github.com/nameocean/nameokv nameokv-server
cargo install --locked --path crates/nameokv-server   # from a checkout
```

`nameokv-server --version` and `INFO server` report the version, the git
commit and the build target. Changes per release: [CHANGELOG.md](CHANGELOG.md).

## Quick start

```bash
cargo run --release -p nameokv-server -- --port 6379
redis-cli -p 6379 set hello world
redis-cli -p 6379 get hello
```

With a config file (the reference server's syntax; existing config files work):

```bash
nameokv-server /etc/nameokv.conf --port 6380   # options after the file win
```

See [Configuration file](#configuration-file) and the [configuration reference](docs/configuration.md). Options:

| Flag | Default | |
|---|---|---|
| `--bind <addr> ...` | `127.0.0.1` | listen addresses (`-::1`: optional, `*` / `::*`: all IPv4 / IPv6) |
| `--port <port>` | `6379` | TCP port |
| `--databases <n>` | `16` | number of databases (`SELECT 0` … `SELECT n-1`) |
| `--dir <path>` | `.` | where the snapshot lives |
| `--dbfilename <name>` | `dump.rdb` | snapshot file name |
| `--save "<sec> <writes> ..."` | `3600 1 300 100 60 10000` | auto-snapshot rules; `""` disables |
| `--appendonly yes\|no` | `no` | log every write to an append-only file |
| `--appendfsync always\|everysec\|no` | `everysec` | when the log is fsynced |
| `--appenddirname <name>` | `appendonlydir` | AOF directory inside `--dir` |
| `--appendfilename <name>` | `appendonly.aof` | AOF file name prefix |

Every config-file directive also works as an option: `--hz`, `--slowlog-log-slower-than`, `--pidfile`, `--logfile`, ... (`nameokv-server --help` lists them).

## Configuration file

`nameokv-server [config-file] [--directive value ...]` reads a config file in the reference server's syntax (`-` reads it from standard input), then applies the command-line options, so they override it.

- One directive per line, `#` comments, case-insensitive names, `"..."` and `'...'` quoting with the reference escapes. `include <path>` reads another file in place; a `*` in the file name reads every match in name order.
- Supported: `bind`, `port`, `databases`, `dir`, `dbfilename`, `save`, `appendonly`, `appendfsync`, `appenddirname`, `appendfilename`, `requirepass`, `user`, `aclfile`, `acl-pubsub-default`, `acllog-max-len`, `tls-port` and the `tls-*` settings in [docs/security.md](docs/security.md), `protected-mode`, `maxclients`, `timeout`, `maxmemory`, `maxmemory-policy`, `maxmemory-samples`, `busy-reply-threshold` (`lua-time-limit`), `connection-threads`, `hz`, `slowlog-log-slower-than`, `slowlog-max-len`, `pidfile`, `logfile`, `include`. As upstream, the first `save` line replaces the default rules and later ones (command line included) add to them; `save ""` clears them.
- The reference server's other directives (encoding and defrag tuning, lazyfree, replication timeouts, ...) are accepted, have no effect, and are listed once at startup. Its stock config file starts unchanged.
- Directives whose silent omission would change what clients see or who may connect stop startup with an error: `rename-command`, `replicaof`, `loadmodule`, `cluster-enabled yes`, `daemonize yes` (run under a service manager instead).
- Errors are fatal and point at the line, in the reference format (`*** FATAL CONFIG FILE ERROR ***`, `>>> 'port abc'`).
- `CONFIG REWRITE` writes the current settings back into the file: each directive replaces its first line (later duplicates become blank lines), comments and other directives stay, and settings the file doesn't mention are appended under `# Generated by CONFIG REWRITE` when they differ from the default. `INFO server` shows `config_file`.

## Persistence (RDB snapshots)

NameoKV reads and writes the standard **RDB format**, so you can move data in both directions:

- **From Redis/Valkey to NameoKV:** point `--dir` at an existing `dump.rdb` (RDB v1–13, including listpack, ziplist, intset and quicklist encodings and LZF-compressed strings).
- **From NameoKV to Redis/Valkey:** NameoKV writes RDB v11, which Redis ≥ 7.2 and Valkey ≥ 7.2 load directly.

Verified against Redis 8.6: a dump with every type and encoding round-trips both ways with identical contents.

- `SAVE` writes synchronously, encoding on several threads; `BGSAVE` takes a copy-on-write snapshot (no copy up front: a part of the keyspace is copied only if it changes before it has been written) and writes it on background threads.
- Snapshots are written to a temp file, fsynced and renamed, so a crash never leaves a half-written `dump.rdb`.
- The `--save` rules trigger `BGSAVE` automatically. On Ctrl-C or SIGTERM, a final snapshot is written if rules are configured.
- A snapshot that can't be read stops startup instead of being silently overwritten.
- Every database is saved and loaded. A file with keys in a database beyond `--databases` stops startup instead of losing them.
- Hash fields with their own TTL load and save (Redis 7.4+ and Valkey 9 files); a snapshot holding some is written as RDB 12, which Redis 7.4 and later read, and one without stays RDB 11.
- Not supported yet: module data, functions, set members with their own TTL (Redis 8.12), and the IDMP state of Redis 8.6 streams (loaded and dropped). Streams themselves load and save in every RDB stream format.

## Persistence (AOF)

With `--appendonly yes`, every write is logged before its reply is sent. NameoKV uses the **multi-part AOF layout of Redis/Valkey 7+**: a directory holding a base snapshot, incremental command logs and a manifest naming them. An `appendonlydir` from either server loads in NameoKV, and NameoKV's loads in them.

Verified against Redis 8.6: an AOF written by Redis (with an RDB or AOF-format base) loads in NameoKV with identical contents, and the reverse.

- `appendfsync always` fsyncs before replying. Concurrent writers share one fsync (group commit). `everysec` fsyncs once a second from a background thread. `no` leaves flushing to the OS.
- The log is replayable at any time: relative expiries are logged as absolute times (`SET … PXAT`, `PEXPIREAT`), `SPOP` is logged as the `SREM` it performed, and float increments as the value they produced.
- `BGREWRITEAOF` (or automatically when the log reaches 64 MB and doubles the base) starts a new log file, writes a fresh base snapshot in the background, then swaps the manifest and deletes the old files. The manifest is replaced atomically, so a crash at any point loses nothing.
- After a crash mid-write, the incomplete last command is cut off with a warning. Corruption anywhere else stops startup.
- If the log can't be written, write commands are refused (`MISCONF`) until it recovers, so nothing is acknowledged that isn't logged.
- With AOF enabled it takes precedence over `dump.rdb` at startup. Turning AOF on for existing data creates the log from the loaded snapshot.
- A single-file `appendonly.aof` from servers before 7.0 is moved into `appendonlydir` with a manifest on the first start, as the reference server does when it upgrades.

Tested by killing the server with `kill -9` while 50 clients write: every acknowledged write survives, with `always` and with `everysec`. Rewrites under load lose nothing either.

## Iteration (SCAN)

`SCAN`, `HSCAN`, `SSCAN` and `ZSCAN` give the reference server's guarantee: every element that exists for the whole scan is returned, however much the data changes in between. The cursor is a position in hash space, not in a table, so it stays valid when the keyspace grows, shrinks or rehashes.

- The keyspace, hashes and sets are stored in hash order, so each `SCAN`/`HSCAN`/`SSCAN` call does work in proportion to `COUNT`, not to the size of the collection; `ZSCAN` uses the sorted set's member index the same way.
- `HSCAN`, `SSCAN` and `ZSCAN` return collections of up to 128 elements in one call, like the reference server's compact encodings. Larger collections take about 32 calls, and each call walks the whole collection, so very large collections cost more per call than in the reference server.
- `OBJECT ENCODING` reports the encoding the reference server would use at its default limits. `OBJECT IDLETIME` (and `OBJECT FREQ` under an LFU policy) report real access data.

## Transactions

`MULTI` / `EXEC` / `DISCARD` / `WATCH` / `UNWATCH` behave like the reference server; replies were diffed line by line against Redis 8.6:

- Queued commands run back to back under one lock, so no other client sees a half-applied transaction. A command that fails at runtime (e.g. `WRONGTYPE`) doesn't stop the others.
- An unknown command or a wrong argument count while queuing makes `EXEC` fail with `EXECABORT`.
- `EXEC` returns a null reply if a watched key was written to (or expired) since `WATCH`, in its own database. Watches end with `EXEC`, `DISCARD`, `UNWATCH`, `RESET` or disconnect.
- With AOF on, a transaction is logged between `MULTI` and `EXEC`; one cut off by a crash is dropped at startup rather than half-replayed.

Any successful write command on a watched key counts as a change, even one that left the value as it was. Clients just retry.

## Security and limits

- `--requirepass <pass>` makes clients authenticate with `AUTH <pass>`, `AUTH default <pass>` or `HELLO 2 AUTH default <pass>` before anything else; until then every command but `AUTH`, `HELLO`, `QUIT` and `RESET` gets `NOAUTH`. `RESET` logs the client out again. Passwords are compared in constant time. Replies match Redis 8.6.
- **Protected mode** (on by default, `--protected-mode no` to turn off): without a password, connections from anywhere but loopback are refused with `-DENIED`, so binding to `0.0.0.0` by mistake doesn't expose the data.
- `--maxclients <n>` (default 10000): further connections get `-ERR max number of clients reached` and are closed.
- `--timeout <secs>` (default 0, off): idle clients are closed. Subscribers and blocked clients are left alone.
- `INFO` reports `connected_clients`, `maxclients` and `blocked_clients`; `CONFIG GET` shows the settings and `CONFIG SET` changes them at runtime.
- **Users**: `ACL SETUSER`, `user` lines or an `aclfile` give each client its own password, commands, keys and channels, with the reference server's rules.
- **TLS** 1.2 and 1.3 on `tls-port`, with client certificates if you want them, and new certificates without a restart.

How to set both up: [docs/security.md](docs/security.md). Put passwords in the config file (readable only by the server) rather than on the command line, where the process list shows them.

## Memory limits

`--maxmemory 2gb` caps memory; `--maxmemory-policy` says what happens at the cap. All the reference server's policies are there: `noeviction` (default), `allkeys-lru`, `volatile-lru`, `allkeys-lfu`, `volatile-lfu`, `allkeys-random`, `volatile-random` and `volatile-ttl`.

- Memory is measured with a counting allocator: every heap byte the server holds, like `used_memory` upstream. The count is sharded per thread, so it costs no measurable throughput.
- Over the limit, keys are evicted before the next command runs. LRU and LFU sample `--maxmemory-samples` keys (default 5) per database into a pool of the best 16 candidates, as upstream does; `volatile-ttl` is exact. An eviction is a `DEL`, so the AOF records it and `WATCH` sees it.
- If nothing can be evicted (`noeviction`, or no keys with a TTL for `volatile-*`), commands that can grow memory get `OOM command not allowed when used memory > 'maxmemory'.`. Reads and deletes still work. A queued one fails the transaction.
- Every key carries an LRU clock (100 ms resolution) or an LFU counter (logarithmic, decaying once a minute). Reads and writes update it; `OBJECT` doesn't.
- `INFO` reports `used_memory`, `used_memory_peak`, `maxmemory`, `maxmemory_policy` and `evicted_keys`. `MEMORY USAGE key [SAMPLES n]` estimates one key; `MEMORY STATS|DOCTOR|PURGE|MALLOC-STATS|HELP` exist.

Per string key, NameoKV uses somewhat more memory than the reference server (see [benchmarks](docs/benchmarks.md#memory-per-key-and-startup)), so the same `maxmemory` holds a little fewer keys.

The keyspace, hashes and sets grow and shrink incrementally: a resize moves a few slots on each write instead of all at once, so there is no pause and no one-off memory spike when a table doubles at millions of keys.

## Blocking commands

`BLPOP`, `BRPOP`, `BLMOVE`, `BRPOPLPUSH`, `BLMPOP`, `BZPOPMIN`, `BZPOPMAX` and `BZMPOP` wait until one of their keys has something to pop, or until the timeout (in seconds, fractions allowed, `0` = forever). Replies and errors were diffed against Redis 8.6:

- Waiting clients are served first come, first served, right after the write that fed their key (after the whole transaction, for `EXEC`), before any other client runs. A single `RPUSH` of several elements can serve several waiters.
- A served pop is the plain command that ran (`LPOP`, `LMOVE`, `ZPOPMIN`, ...): that is what the AOF records, and what `WATCH` sees. A blocking command itself is never logged.
- Inside `MULTI`, and after the timeout, they reply with a null instead of blocking. A client that disconnects while waiting is simply dropped from the queue.
- Commands pipelined behind a blocked command run once it returns.
- `INFO` reports `blocked_clients`.

## Lua scripting

`EVAL`, `EVALSHA`, `EVAL_RO`, `EVALSHA_RO` and `SCRIPT LOAD|EXISTS|FLUSH|KILL|HELP` run Lua 5.1 scripts the way the reference server does. Replies, error texts and sandbox behavior were diffed against Redis 8.6 over about 150 cases.

- Scripts run atomically: nothing else sees or touches their keys while one runs.
- Scripts run in parallel. A script that only uses the keys it declares in `KEYS` locks just those keys' stripes (one Lua state per core), so scripts and commands on other keys keep running. Undeclared keys still work, as in standalone Redis (libraries such as BullMQ build key names inside the script): the first time a script reaches past its `KEYS`, it starts over with the whole keyspace to itself, which costs nothing if it hasn't written yet. If it has, an undeclared key whose stripe can be locked without risking a deadlock is simply locked; otherwise its writes are put back first, so no one ever sees half a script. That script then always runs with the whole keyspace. The same goes for scripts that `SELECT`, call keyspace-wide commands (`KEYS`, `SCAN`, `DBSIZE`, `FLUSHALL`, `PUBLISH`, ...) or write to a value too big to save cheaply before the write (over 128 elements or 64 KB).
- `redis.call`, `redis.pcall`, `redis.error_reply`, `redis.status_reply`, `redis.sha1hex`, `redis.log`, `redis.setresp(2)` and the `redis.REDIS_VERSION` constants are available, plus the `cjson`, `cmsgpack`, `bit` and `struct` libraries.
- Same sandbox as upstream: globals are read-only, no `io`, `os` (only `os.clock`), `require`, `loadfile`, `dofile` or `debug`.
- `#!lua flags=no-writes,allow-oom` shebangs are honored, and so is `EVAL_RO`. Commands that can't run in a script (`MULTI`, `SUBSCRIBE`, `CONFIG`, ...) are refused.
- A script's `SELECT` doesn't change the caller's database.
- Scripts are replicated as their effects: the AOF records the writes a script made, wrapped in `MULTI` … `EXEC`, never the `EVAL`. A script that only reads logs nothing. If the server dies mid-script, loading drops the unfinished transaction.
- Scripts sent with `EVAL` are cached for `EVALSHA`; past 500 of them, the oldest are forgotten, as upstream. `SCRIPT LOAD` scripts stay until `SCRIPT FLUSH`.
- After `--busy-reply-threshold` (alias `--lua-time-limit`, default 5000 ms), other clients get `BUSY`. `SCRIPT KILL` then stops the slow script if it hasn't written anything (quick scripts running beside it are left alone). Otherwise `UNKILLABLE` is returned, and only `SHUTDOWN NOSAVE` remains.

Not supported: `FUNCTION`/`FCALL` and `SCRIPT DEBUG`. `redis.setresp(3)` works: replies reach the script in RESP3 form (`nil`, `{map=...}`, `{set=...}`, `{double=...}`), and a script can return those tables, which RESP2 clients receive in their RESP2 form. Throughput: see [docs/benchmarks.md](docs/benchmarks.md).

## RESP3

`HELLO 3` switches a connection to RESP3, the protocol current clients ask for first (redis-py 8, node-redis 6, go-redis v9, and Sidekiq 7+, which requires it). Replies then use the RESP3 types where the reference server does, verified reply by reply against it (2026-12-08): maps for `HGETALL`, `CONFIG GET`, `HELLO`, `MEMORY STATS` and `COMMAND DOCS`; sets for `SMEMBERS`, `SINTER`/`SUNION`/`SDIFF` and `SPOP` with a count; doubles for scores (`ZSCORE`, `ZINCRBY`, `ZMSCORE`, `ZADD ... INCR`, `ZRANK ... WITHSCORE`); `[member, score]` pairs for `WITHSCORES`/`WITHVALUES` replies and popped members; verbatim text for `INFO`, `CLIENT INFO|LIST` and `MEMORY DOCTOR`; `_` for every null; push frames for pub/sub. `HELLO 2` or `RESET` goes back to RESP2. Not yet: client-side caching (`CLIENT TRACKING`).

## Pub/Sub

Channel and pattern subscriptions work as clients expect: confirmations per channel, `message`/`pmessage` pushes, subscriber mode (over RESP2 only pub/sub commands, `PING`, `QUIT` and `RESET` are allowed while subscribed; over RESP3 everything is, and messages arrive as push frames), and cleanup when a client disconnects.

Each message is encoded once and shared by all its subscribers. A subscriber that stops reading is disconnected once more than **32 MB** of messages are waiting for it, the same as the reference server's default pub/sub output limit, so one slow consumer can't exhaust the server's memory.

Keyspace notifications (since 0.1.2) publish what happens to keys: `notify-keyspace-events Ex` sends the name of every expired key to `__keyevent@<db>__:expired`, `KEA` sends every change. Flags, events and their order are those of Redis 8.6; they are off by default. Expired keys are announced when they are removed: on the next access, or by the background sweep that runs every 100 ms.

Not yet: sharded pub/sub (`SSUBSCRIBE`/`SPUBLISH`).

## Introspection and runtime settings

- `CLIENT LIST|INFO|KILL|SETNAME|GETNAME|SETINFO|ID|PAUSE|UNPAUSE|UNBLOCK|NO-EVICT|NO-TOUCH|GETREDIR|HELP` behave like the reference server, including the `CLIENT LIST` line format and both `CLIENT KILL` forms. `CLIENT PAUSE ... WRITE` holds back writes (and `EVAL`, `PUBLISH`, `EXEC` with writes), stops expiry and eviction; reads go on.
- `COMMAND`, `COMMAND COUNT|INFO|DOCS|LIST [FILTERBY ...]|GETKEYS|GETKEYSANDFLAGS` answer from metadata generated from the reference server (`scripts/gen_command_meta.py`). Key specs and documentation text are not included.
- `INFO` has the server, clients, memory, persistence, stats, replication (a master with no replicas), cpu, modules, commandstats, errorstats, cluster and keyspace sections, with `default`, `all` and `everything`.
- Command statistics count execution time with the command's locks held, and calls refused before running (wrong arity, `NOAUTH`, `OOM`, ...) as rejected, like the reference server. `SLOWLOG GET|LEN|RESET` records slow commands (`slowlog-log-slower-than`, `slowlog-max-len`).
- `CONFIG SET` changes `maxmemory`, `maxmemory-policy`, `maxmemory-samples`, `timeout`, `maxclients`, `protected-mode`, `requirepass`, `tls-*` (except the port), `acl-pubsub-default`, `acllog-max-len`, `busy-reply-threshold` (`lua-time-limit`), `save`, `appendfsync`, `slowlog-*` and `hz` at runtime; every pair is validated before any is applied. Listen address, data paths and `databases` are immutable. `CONFIG RESETSTAT` resets the counters; `CONFIG REWRITE` updates the config file (an error when the server started without one).

## Supported commands (v0.2)

Every command of the reference server, with what NameoKV does with it: [docs/commands.md](docs/commands.md).

| Group | Commands |
|---|---|
| Strings | `GET` `SET` (EX/PX/EXAT/PXAT/NX/XX/GET/KEEPTTL) `MGET` `MSET` `MSETNX` `SETNX` `SETEX` `PSETEX` `GETSET` `GETDEL` `GETEX` `APPEND` `STRLEN` `SETRANGE` `GETRANGE` `INCR` `DECR` `INCRBY` `DECRBY` `INCRBYFLOAT` |
| Bitmaps | `SETBIT` `GETBIT` `BITCOUNT` (BYTE/BIT) `BITPOS` (BYTE/BIT) `BITOP` (AND/OR/XOR/NOT/DIFF/DIFF1/ANDOR/ONE) `BITFIELD` `BITFIELD_RO` |
| HyperLogLog | `PFADD` `PFCOUNT` `PFMERGE` |
| Hashes | `HSET` `HMSET` `HSETNX` `HSETEX` `HGET` `HMGET` `HDEL` `HEXISTS` `HLEN` `HSTRLEN` `HKEYS` `HVALS` `HGETALL` `HINCRBY` `HINCRBYFLOAT` `HRANDFIELD` `HGETDEL` `HGETEX` `HSCAN` (NOVALUES) |
| Hash field TTLs | `HEXPIRE` `HPEXPIRE` `HEXPIREAT` `HPEXPIREAT` (NX/XX/GT/LT) `HTTL` `HPTTL` `HEXPIRETIME` `HPEXPIRETIME` `HPERSIST`, and the deadlines of `HSETEX`/`HGETEX` |
| Lists | `LPUSH` `RPUSH` `LPUSHX` `RPUSHX` `LPOP` `RPOP` `LLEN` `LINDEX` `LSET` `LRANGE` `LTRIM` `LREM` `LINSERT` `LPOS` `LMOVE` `RPOPLPUSH` `LMPOP` `BLPOP` `BRPOP` `BLMOVE` `BRPOPLPUSH` `BLMPOP` |
| Sets | `SADD` `SREM` `SMEMBERS` `SISMEMBER` `SMISMEMBER` `SCARD` `SPOP` `SRANDMEMBER` `SMOVE` `SINTER` `SUNION` `SDIFF` `SINTERSTORE` `SUNIONSTORE` `SDIFFSTORE` `SINTERCARD` `SSCAN` |
| Geo | `GEOADD` `GEOPOS` `GEODIST` `GEOHASH` `GEOSEARCH` `GEOSEARCHSTORE` `GEORADIUS` `GEORADIUSBYMEMBER` (and their `_RO` forms) |
| Sorted sets | `ZADD` (NX/XX/GT/LT/CH/INCR) `ZINCRBY` `ZSCORE` `ZMSCORE` `ZREM` `ZCARD` `ZCOUNT` `ZRANK` `ZREVRANK` `ZRANGE` (BYSCORE/BYLEX/REV/LIMIT/WITHSCORES) `ZRANGESTORE` `ZREVRANGE` `ZRANGEBYSCORE` `ZREVRANGEBYSCORE` `ZRANGEBYLEX` `ZREVRANGEBYLEX` `ZLEXCOUNT` `ZUNION` `ZINTER` `ZDIFF` `ZUNIONSTORE` `ZINTERSTORE` `ZDIFFSTORE` `ZINTERCARD` `ZRANDMEMBER` `ZPOPMIN` `ZPOPMAX` `ZREMRANGEBYSCORE` `ZREMRANGEBYRANK` `ZREMRANGEBYLEX` `ZSCAN` `ZMPOP` `BZPOPMIN` `BZPOPMAX` `BZMPOP` |
| Keys | `DEL` `UNLINK` `EXISTS` `TYPE` `KEYS` `SCAN` (MATCH/COUNT/TYPE) `RANDOMKEY` `TOUCH` `OBJECT` `RENAME` `RENAMENX` `COPY` `MOVE` `SWAPDB` `EXPIRE` `PEXPIRE` `EXPIREAT` `PEXPIREAT` `EXPIRETIME` `PEXPIRETIME` `TTL` `PTTL` `PERSIST` `DUMP` `RESTORE` `SORT` `SORT_RO` `DBSIZE` `FLUSHDB` `FLUSHALL` |
| Transactions | `MULTI` `EXEC` `DISCARD` `WATCH` `UNWATCH` |
| Scripting | `EVAL` `EVALSHA` `EVAL_RO` `EVALSHA_RO` `SCRIPT LOAD\|EXISTS\|FLUSH\|KILL\|HELP` |
| Users | `ACL SETUSER\|GETUSER\|DELUSER\|LIST\|USERS\|WHOAMI\|CAT\|LOG\|LOAD\|SAVE\|GENPASS\|DRYRUN` |
| Connection | `PING` `ECHO` `SELECT` `QUIT` `AUTH` `HELLO 2|3` (AUTH/SETNAME) `CLIENT` (all subcommands except `TRACKING`/`REPLY`/`CACHING`) |
| Pub/Sub | `SUBSCRIBE` `UNSUBSCRIBE` `PSUBSCRIBE` `PUNSUBSCRIBE` `PUBLISH` `PUBSUB CHANNELS\|NUMSUB\|NUMPAT` `RESET` |
| Persistence | `SAVE` `BGSAVE` `BGREWRITEAOF` `LASTSAVE` `SHUTDOWN [NOSAVE\|SAVE]` |
| Server | `INFO` `MEMORY` `COMMAND` `CONFIG GET\|SET\|RESETSTAT\|REWRITE` `SLOWLOG` `TIME` `WAIT` `WAITAOF` |

HyperLogLog values use the reference server's string format (sparse and dense encodings, cached count), byte for byte, so `GET`/`SET` and `DUMP`/`RESTORE` move them between servers. `RESTORE` accepts payloads from other servers in any RDB encoding (listpack, intset, quicklist, ...); `DUMP` writes RDB 11, which servers from 7.2 on load (RDB 12, for 7.4 on, for a hash with field TTLs). `WAIT` returns 0 (no replicas); `WAITAOF` fsyncs the AOF and reports it.

Pipelining and inline commands are supported. Each command locks only the stripes of the keys it names, so clients working on different keys don't wait for each other; commands that span the keyspace (`KEYS`, `FLUSHALL`, `EXEC`, ...) take it exclusively. Type mismatches return `WRONGTYPE`, and collections that become empty are deleted, as clients expect.

## Compatibility testing

Every push runs real client libraries against a release build, through their own APIs: redis-py, ioredis, node-redis, go-redis and Jedis, plus Celery (worker, broker and result backend), RQ, pyredisrpc, BullMQ and Sidekiq end to end. The RESP parser, the RDB and `RESTORE` decoder and the AOF loader are fuzzed with cargo-fuzz, and `scripts/soak.py` runs a mixed workload for hours and fails if memory keeps growing. Details and how to run them locally: [compat/README.md](compat/README.md).

## Roadmap

- [x] RESP2 parser/encoder, TCP server, string commands, TTLs
- [x] Hashes, lists, sets, sorted sets
- [x] `SCAN` family
- [x] Blocking commands (`BLPOP`, `BRPOP`, `BLMOVE`, `BZPOPMIN`, ...)
- [x] Lua scripting (`EVAL`, `EVALSHA`, `SCRIPT`)
- [x] `ZRANGEBYLEX` and the other remaining common commands
- [x] O(log n) sorted-set rank (counted B+tree), incremental rehashing
- [x] Client compatibility suites, fuzzing, soak test
- [x] Pub/Sub
- [x] RDB snapshots (Redis/Valkey compatible)
- [x] AOF persistence (Redis/Valkey 7+ multi-part format)
- [x] RESP3 (`HELLO 3`, maps, sets, doubles, push messages)
- [x] Release builds: static Linux and macOS binaries, container image, systemd unit
- [x] Streams: `XADD`, `XRANGE`, `XREAD` (with `BLOCK`), `XTRIM`, ... (BullMQ and RQ run)
- [x] Stream consumer groups (`XGROUP`, `XREADGROUP`, `XACK`, `XCLAIM`, ...) and `XINFO`
- [x] Multi-core: thread-per-core connections, striped keyspace
- [x] Unix socket, newer RDB files (Redis 7.4-8.12, Valkey 9), keyspace notifications (0.1.2)
- [x] `unixsocketgroup`, `LCS`, `DELEX`, `DIGEST`, `MSETEX`, a full 24-hour soak (0.1.3)
- [x] Hash field TTLs (`HEXPIRE`, ...), less memory per key with a TTL, `SORT`, `GEO*`, upgrades without downtime (0.2.0)

Next, in this order ([details](TODO.md#next-releases-decided-2026-12-15)):

- [x] 0.3: TLS, ACL users (on `main`, not released yet)
- [ ] 0.4: replication, starting as a replica of Redis or Valkey
- [ ] Later: client-side caching (`CLIENT TRACKING`), cluster mode

## Layout

```
crates/
  nameokv-protocol/   RESP parser and encoder (no dependencies)
  nameokv-server/     the server binary and command implementations
compat/               client library and job queue suites (compat/run.sh)
fuzz/                 cargo-fuzz targets and seed files
packaging/            config files and the systemd unit
docs/                 compatibility table, migration guide, configuration, benchmarks
scripts/              soak test, command table generator
```

## License

BSD-3-Clause © NameOcean. See [LICENSE](LICENSE).

Redis is a registered trademark of Redis Ltd. NameoKV is not affiliated with or endorsed by Redis Ltd.
