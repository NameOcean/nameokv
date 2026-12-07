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

Options: `--bind <addr>` (default `127.0.0.1`), `--port <port>` (default `6379`).

## Supported commands (v0.1)

| Group | Commands |
|---|---|
| Strings | `GET` `SET` (EX/PX/EXAT/PXAT/NX/XX/GET/KEEPTTL) `MGET` `MSET` `APPEND` `STRLEN` `INCR` `DECR` `INCRBY` `DECRBY` |
| Hashes | `HSET` `HMSET` `HSETNX` `HGET` `HMGET` `HDEL` `HEXISTS` `HLEN` `HSTRLEN` `HKEYS` `HVALS` `HGETALL` `HINCRBY` `HINCRBYFLOAT` |
| Lists | `LPUSH` `RPUSH` `LPUSHX` `RPUSHX` `LPOP` `RPOP` `LLEN` `LINDEX` `LSET` `LRANGE` `LTRIM` `LREM` `LINSERT` `LPOS` `LMOVE` `RPOPLPUSH` |
| Sets | `SADD` `SREM` `SMEMBERS` `SISMEMBER` `SMISMEMBER` `SCARD` `SPOP` `SRANDMEMBER` `SMOVE` `SINTER` `SUNION` `SDIFF` `SINTERSTORE` `SUNIONSTORE` `SDIFFSTORE` |
| Sorted sets | `ZADD` (NX/XX/GT/LT/CH/INCR) `ZINCRBY` `ZSCORE` `ZMSCORE` `ZREM` `ZCARD` `ZCOUNT` `ZRANK` `ZREVRANK` `ZRANGE` (BYSCORE/REV/LIMIT/WITHSCORES) `ZREVRANGE` `ZRANGEBYSCORE` `ZREVRANGEBYSCORE` `ZPOPMIN` `ZPOPMAX` |
| Keys | `DEL` `UNLINK` `EXISTS` `TYPE` `KEYS` `EXPIRE` `PEXPIRE` `TTL` `PTTL` `PERSIST` `DBSIZE` `FLUSHDB` `FLUSHALL` |
| Connection | `PING` `ECHO` `SELECT 0` `QUIT` `HELLO 2` `CLIENT` (stub) |
| Server | `INFO` `COMMAND` (stub) `CONFIG GET` (read-only defaults) |

Pipelining and inline commands are supported. Type mismatches return `WRONGTYPE`, and collections that become empty are deleted, as clients expect.

## Roadmap

- [x] RESP2 parser/encoder, TCP server, string commands, TTLs
- [x] Hashes, lists, sets, sorted sets
- [ ] Blocking list commands (`BLPOP`, `BRPOP`, `BLMOVE`), `ZRANGEBYLEX`, `SCAN` family
- [ ] O(log n) sorted-set rank (skip list / order-statistic tree)
- [ ] Pub/Sub
- [ ] RDB snapshots and AOF persistence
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
