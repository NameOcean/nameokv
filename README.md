# NameoKV

**A fast, memory-safe, Redis-protocol-compatible key-value server written in Rust — by [NameOcean](https://github.com/nameocean).**

NameoKV speaks RESP, so existing clients (`redis-cli`, `redis-py`, `ioredis`, `go-redis`, …) work without changes.
It is a clean-room implementation: written from the protocol and documented command behavior, not ported from any existing codebase.

> **Status:** early development (v0.1). Not ready for production yet.

## Why

- **Memory safety:** no use-after-free or buffer overflows in the hot path.
- **Multi-core by design:** the goal is a thread-per-core architecture instead of a single event loop.
- **Truly open source:** BSD-3-Clause, forever. NameOcean builds and sponsors it as part of giving back to open source.

## Quick start

```bash
cargo run --release -p nameokv-server -- --port 6379
redis-cli -p 6379 set hello world
redis-cli -p 6379 get hello
```

Options:

| Flag | Default | |
|---|---|---|
| `--bind <addr>` | `127.0.0.1` | listen address |
| `--port <port>` | `6379` | TCP port |
| `--databases <n>` | `16` | number of databases (`SELECT 0` … `SELECT n-1`) |
| `--dir <path>` | `.` | where the snapshot lives |
| `--dbfilename <name>` | `dump.rdb` | snapshot file name |
| `--save "<sec> <writes> ..."` | `3600 1 300 100 60 10000` | auto-snapshot rules; `""` disables |
| `--appendonly yes\|no` | `no` | log every write to an append-only file |
| `--appendfsync always\|everysec\|no` | `everysec` | when the log is fsynced |
| `--appenddirname <name>` | `appendonlydir` | AOF directory inside `--dir` |
| `--appendfilename <name>` | `appendonly.aof` | AOF file name prefix |

## Persistence (RDB snapshots)

NameoKV reads and writes the standard **RDB format**, so you can move data in both directions:

- **From Redis/Valkey to NameoKV:** point `--dir` at an existing `dump.rdb` (RDB v1–13, including listpack, ziplist, intset and quicklist encodings and LZF-compressed strings).
- **From NameoKV to Redis/Valkey:** NameoKV writes RDB v11, which Redis ≥ 7.2 and Valkey ≥ 7.2 load directly.

Verified against Redis 8.6: a dump with every type and encoding round-trips both ways with identical contents.

- `SAVE` writes synchronously; `BGSAVE` copies the keyspace (a short pause) and writes it on a background thread.
- Snapshots are written to a temp file, fsynced and renamed, so a crash never leaves a half-written `dump.rdb`.
- The `--save` rules trigger `BGSAVE` automatically. On Ctrl-C or SIGTERM, a final snapshot is written if rules are configured.
- A snapshot that can't be read stops startup instead of being silently overwritten.
- Every database is saved and loaded. A file with keys in a database beyond `--databases` stops startup instead of losing them.
- Not supported yet: streams, module data, functions and hash field TTLs.

## Persistence (AOF)

With `--appendonly yes`, every write is logged before its reply is sent. NameoKV uses the **multi-part AOF layout of Redis/Valkey 7+**: a directory holding a base snapshot, incremental command logs and a manifest naming them. An `appendonlydir` from either server loads in NameoKV, and NameoKV's loads in them.

Verified against Redis 8.6: an AOF written by Redis (with an RDB or AOF-format base) loads in NameoKV with identical contents, and the reverse.

- `appendfsync always` fsyncs before replying. Concurrent writers share one fsync (group commit). `everysec` fsyncs once a second from a background thread. `no` leaves flushing to the OS.
- The log is replayable at any time: relative expiries are logged as absolute times (`SET … PXAT`, `PEXPIREAT`), `SPOP` is logged as the `SREM` it performed, and float increments as the value they produced.
- `BGREWRITEAOF` (or automatically when the log reaches 64 MB and doubles the base) starts a new log file, writes a fresh base snapshot in the background, then swaps the manifest and deletes the old files. The manifest is replaced atomically, so a crash at any point loses nothing.
- After a crash mid-write, the incomplete last command is cut off with a warning. Corruption anywhere else stops startup.
- If the log can't be written, write commands are refused (`MISCONF`) until it recovers, so nothing is acknowledged that isn't logged.
- With AOF enabled it takes precedence over `dump.rdb` at startup. Turning AOF on for existing data creates the log from the loaded snapshot.

Tested by killing the server with `kill -9` while 50 clients write: every acknowledged write survives, with `always` and with `everysec`. Rewrites under load lose nothing either.

## Iteration (SCAN)

`SCAN`, `HSCAN`, `SSCAN` and `ZSCAN` give the reference server's guarantee: every element that exists for the whole scan is returned, however much the data changes in between. The cursor is a position in hash space, not in a table, so it stays valid when the keyspace grows, shrinks or rehashes.

- `SCAN` uses a small index of the keyspace (about 40 bytes per key), so each call does work in proportion to `COUNT`, not to the number of keys.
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
- `INFO` reports `connected_clients`, `maxclients` and `blocked_clients`; `CONFIG GET` shows the settings.

Only the `default` user exists, as with `requirepass` upstream; ACL users are planned after the MVP. Pass `--requirepass` from a file or secret store rather than typing it where shell history keeps it: until the configuration file arrives, it is visible in the process list.

## Memory limits

`--maxmemory 2gb` caps memory; `--maxmemory-policy` says what happens at the cap. All the reference server's policies are there: `noeviction` (default), `allkeys-lru`, `volatile-lru`, `allkeys-lfu`, `volatile-lfu`, `allkeys-random`, `volatile-random` and `volatile-ttl`.

- Memory is measured with a counting allocator: every heap byte the server holds, like `used_memory` upstream. The count is sharded per thread, so it costs no measurable throughput.
- Over the limit, keys are evicted before the next command runs. LRU and LFU sample `--maxmemory-samples` keys (default 5) per database into a pool of the best 16 candidates, as upstream does; `volatile-ttl` is exact. An eviction is a `DEL`, so the AOF records it and `WATCH` sees it.
- If nothing can be evicted (`noeviction`, or no keys with a TTL for `volatile-*`), commands that can grow memory get `OOM command not allowed when used memory > 'maxmemory'.`. Reads and deletes still work. A queued one fails the transaction.
- Every key carries an LRU clock (100 ms resolution) or an LFU counter (logarithmic, decaying once a minute). Reads and writes update it; `OBJECT` doesn't.
- `INFO` reports `used_memory`, `used_memory_peak`, `maxmemory`, `maxmemory_policy` and `evicted_keys`. `MEMORY USAGE key [SAMPLES n]` estimates one key; `MEMORY STATS|DOCTOR|PURGE|MALLOC-STATS|HELP` exist.

Per key, NameoKV currently uses more memory than the reference server (about 295 bytes against 176 for a 100-byte string value), so the same `maxmemory` holds fewer keys. Making the keyspace more compact is on the roadmap.

## Blocking commands

`BLPOP`, `BRPOP`, `BLMOVE`, `BRPOPLPUSH`, `BLMPOP`, `BZPOPMIN`, `BZPOPMAX` and `BZMPOP` wait until one of their keys has something to pop, or until the timeout (in seconds, fractions allowed, `0` = forever). Replies and errors were diffed against Redis 8.6:

- Waiting clients are served first come, first served, right after the write that fed their key (after the whole transaction, for `EXEC`), before any other client runs. A single `RPUSH` of several elements can serve several waiters.
- A served pop is the plain command that ran (`LPOP`, `LMOVE`, `ZPOPMIN`, ...): that is what the AOF records, and what `WATCH` sees. A blocking command itself is never logged.
- Inside `MULTI`, and after the timeout, they reply with a null instead of blocking. A client that disconnects while waiting is simply dropped from the queue.
- Commands pipelined behind a blocked command run once it returns.
- `INFO` reports `blocked_clients`.

## Pub/Sub

Channel and pattern subscriptions work as clients expect: confirmations per channel, `message`/`pmessage` pushes, subscriber mode (only pub/sub commands, `PING`, `QUIT` and `RESET` are allowed while subscribed), and cleanup when a client disconnects.

Each message is encoded once and shared by all its subscribers. A subscriber that stops reading is disconnected once more than **32 MB** of messages are waiting for it, the same as the reference server's default pub/sub output limit, so one slow consumer can't exhaust the server's memory.

Not yet: sharded pub/sub (`SSUBSCRIBE`/`SPUBLISH`) and RESP3 push messages.

## Supported commands (v0.1)

| Group | Commands |
|---|---|
| Strings | `GET` `SET` (EX/PX/EXAT/PXAT/NX/XX/GET/KEEPTTL) `MGET` `MSET` `MSETNX` `SETNX` `SETEX` `PSETEX` `GETSET` `GETDEL` `GETEX` `APPEND` `STRLEN` `SETRANGE` `GETRANGE` `INCR` `DECR` `INCRBY` `DECRBY` `INCRBYFLOAT` |
| Hashes | `HSET` `HMSET` `HSETNX` `HSETEX` (no field TTLs) `HGET` `HMGET` `HDEL` `HEXISTS` `HLEN` `HSTRLEN` `HKEYS` `HVALS` `HGETALL` `HINCRBY` `HINCRBYFLOAT` `HSCAN` (NOVALUES) |
| Lists | `LPUSH` `RPUSH` `LPUSHX` `RPUSHX` `LPOP` `RPOP` `LLEN` `LINDEX` `LSET` `LRANGE` `LTRIM` `LREM` `LINSERT` `LPOS` `LMOVE` `RPOPLPUSH` `LMPOP` `BLPOP` `BRPOP` `BLMOVE` `BRPOPLPUSH` `BLMPOP` |
| Sets | `SADD` `SREM` `SMEMBERS` `SISMEMBER` `SMISMEMBER` `SCARD` `SPOP` `SRANDMEMBER` `SMOVE` `SINTER` `SUNION` `SDIFF` `SINTERSTORE` `SUNIONSTORE` `SDIFFSTORE` `SSCAN` |
| Sorted sets | `ZADD` (NX/XX/GT/LT/CH/INCR) `ZINCRBY` `ZSCORE` `ZMSCORE` `ZREM` `ZCARD` `ZCOUNT` `ZRANK` `ZREVRANK` `ZRANGE` (BYSCORE/REV/LIMIT/WITHSCORES) `ZREVRANGE` `ZRANGEBYSCORE` `ZREVRANGEBYSCORE` `ZPOPMIN` `ZPOPMAX` `ZREMRANGEBYSCORE` `ZREMRANGEBYRANK` `ZSCAN` `ZMPOP` `BZPOPMIN` `BZPOPMAX` `BZMPOP` |
| Keys | `DEL` `UNLINK` `EXISTS` `TYPE` `KEYS` `SCAN` (MATCH/COUNT/TYPE) `RANDOMKEY` `TOUCH` `OBJECT` `RENAME` `RENAMENX` `COPY` `MOVE` `SWAPDB` `EXPIRE` `PEXPIRE` `EXPIREAT` `PEXPIREAT` `EXPIRETIME` `PEXPIRETIME` `TTL` `PTTL` `PERSIST` `DBSIZE` `FLUSHDB` `FLUSHALL` |
| Transactions | `MULTI` `EXEC` `DISCARD` `WATCH` `UNWATCH` |
| Connection | `PING` `ECHO` `SELECT` `QUIT` `AUTH` `HELLO 2` (AUTH/SETNAME) `CLIENT ID\|SETNAME\|GETNAME` (other subcommands stubbed) |
| Pub/Sub | `SUBSCRIBE` `UNSUBSCRIBE` `PSUBSCRIBE` `PUNSUBSCRIBE` `PUBLISH` `PUBSUB CHANNELS\|NUMSUB\|NUMPAT` `RESET` |
| Persistence | `SAVE` `BGSAVE` `BGREWRITEAOF` `LASTSAVE` `SHUTDOWN [NOSAVE\|SAVE]` |
| Server | `INFO` `MEMORY` `COMMAND` (stub) `CONFIG GET` |

Pipelining and inline commands are supported. Type mismatches return `WRONGTYPE`, and collections that become empty are deleted, as clients expect.

## Roadmap

- [x] RESP2 parser/encoder, TCP server, string commands, TTLs
- [x] Hashes, lists, sets, sorted sets
- [x] `SCAN` family
- [x] Blocking commands (`BLPOP`, `BRPOP`, `BLMOVE`, `BZPOPMIN`, ...)
- [ ] `ZRANGEBYLEX` and the other remaining common commands
- [ ] O(log n) sorted-set rank (skip list / order-statistic tree)
- [x] Pub/Sub
- [x] RDB snapshots (Redis/Valkey compatible)
- [x] AOF persistence (Redis/Valkey 7+ multi-part format)
- [ ] RESP3
- [ ] Thread-per-core sharded keyspace
- [ ] Replication

## Layout

```
crates/
  nameokv-protocol/   RESP parser and encoder (no dependencies)
  nameokv-server/     the server binary and command implementations
```

## License

BSD-3-Clause © NameOcean. See [LICENSE](LICENSE).

Redis is a registered trademark of Redis Ltd. NameoKV is not affiliated with or endorsed by Redis Ltd.
