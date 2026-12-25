//! Every command the server knows, with its argument count (the command
//! name included). Used to reject bad commands while a `MULTI` is queuing,
//! before they run. A test keeps it in step with the dispatcher.

use super::ANY;

#[rustfmt::skip]
const COMMANDS: &[(&str, usize, usize)] = &[
    ("ACL", 2, ANY),
    ("APPEND", 3, 3),
    ("AUTH", 2, ANY),
    ("BGREWRITEAOF", 1, 1),
    ("BGSAVE", 1, 2),
    ("BITCOUNT", 2, ANY),
    ("BITFIELD", 2, ANY),
    ("BITFIELD_RO", 2, ANY),
    ("BITOP", 4, ANY),
    ("BITPOS", 3, ANY),
    ("BLMOVE", 6, 6),
    ("BLMPOP", 5, ANY),
    ("BLPOP", 3, ANY),
    ("BRPOP", 3, ANY),
    ("BRPOPLPUSH", 4, 4),
    ("BZMPOP", 5, ANY),
    ("BZPOPMAX", 3, ANY),
    ("BZPOPMIN", 3, ANY),
    ("CLIENT", 2, ANY),
    ("COMMAND", 1, ANY),
    ("CONFIG", 2, ANY),
    ("COPY", 3, ANY),
    ("DBSIZE", 1, 1),
    ("DECR", 2, 2),
    ("DECRBY", 3, 3),
    ("DEL", 2, ANY),
    ("DELEX", 2, ANY),
    ("DIGEST", 2, 2),
    ("DISCARD", 1, 1),
    ("DUMP", 2, 2),
    ("ECHO", 2, 2),
    ("EVAL", 3, ANY),
    ("EVALSHA", 3, ANY),
    ("EVALSHA_RO", 3, ANY),
    ("EVAL_RO", 3, ANY),
    ("EXEC", 1, 1),
    ("EXISTS", 2, ANY),
    ("EXPIRE", 3, ANY),
    ("EXPIREAT", 3, ANY),
    ("EXPIRETIME", 2, 2),
    ("FLUSHALL", 1, 2),
    ("FLUSHDB", 1, 2),
    ("GEOADD", 5, ANY),
    ("GEODIST", 4, ANY),
    ("GEOHASH", 2, ANY),
    ("GEOPOS", 2, ANY),
    ("GEORADIUS", 6, ANY),
    ("GEORADIUSBYMEMBER", 5, ANY),
    ("GEORADIUSBYMEMBER_RO", 5, ANY),
    ("GEORADIUS_RO", 6, ANY),
    ("GEOSEARCH", 7, ANY),
    ("GEOSEARCHSTORE", 8, ANY),
    ("GET", 2, 2),
    ("GETBIT", 3, 3),
    ("GETDEL", 2, 2),
    ("GETEX", 2, 4),
    ("GETRANGE", 4, 4),
    ("GETSET", 3, 3),
    ("HDEL", 3, ANY),
    ("HELLO", 1, ANY),
    ("HEXISTS", 3, 3),
    ("HEXPIRE", 6, ANY),
    ("HEXPIREAT", 6, ANY),
    ("HEXPIRETIME", 5, ANY),
    ("HGET", 3, 3),
    ("HGETALL", 2, 2),
    ("HGETDEL", 5, ANY),
    ("HGETEX", 5, ANY),
    ("HINCRBY", 4, 4),
    ("HINCRBYFLOAT", 4, 4),
    ("HKEYS", 2, 2),
    ("HLEN", 2, 2),
    ("HMGET", 3, ANY),
    ("HMSET", 4, ANY),
    ("HPERSIST", 5, ANY),
    ("HPEXPIRE", 6, ANY),
    ("HPEXPIREAT", 6, ANY),
    ("HPEXPIRETIME", 5, ANY),
    ("HPTTL", 5, ANY),
    ("HRANDFIELD", 2, ANY),
    ("HSCAN", 3, ANY),
    ("HSET", 4, ANY),
    ("HSETEX", 6, ANY),
    ("HSETNX", 4, 4),
    ("HSTRLEN", 3, 3),
    ("HTTL", 5, ANY),
    ("HVALS", 2, 2),
    ("INCR", 2, 2),
    ("INCRBY", 3, 3),
    ("INCRBYFLOAT", 3, 3),
    ("INFO", 1, ANY),
    ("KEYS", 2, 2),
    ("LASTSAVE", 1, 1),
    ("LCS", 3, ANY),
    ("LINDEX", 3, 3),
    ("LINSERT", 5, 5),
    ("LLEN", 2, 2),
    ("LMOVE", 5, 5),
    ("LMPOP", 4, ANY),
    ("LPOP", 2, 3),
    ("LPOS", 3, ANY),
    ("LPUSH", 3, ANY),
    ("LPUSHX", 3, ANY),
    ("LRANGE", 4, 4),
    ("LREM", 4, 4),
    ("LSET", 4, 4),
    ("LTRIM", 4, 4),
    ("MEMORY", 2, ANY),
    ("MGET", 2, ANY),
    ("MOVE", 3, 3),
    ("MSET", 3, ANY),
    ("MSETEX", 4, ANY),
    ("MSETNX", 3, ANY),
    ("MULTI", 1, 1),
    ("OBJECT", 2, ANY),
    ("PERSIST", 2, 2),
    ("PEXPIRE", 3, ANY),
    ("PEXPIREAT", 3, ANY),
    ("PEXPIRETIME", 2, 2),
    ("PFADD", 2, ANY),
    ("PFCOUNT", 2, ANY),
    ("PFMERGE", 2, ANY),
    ("PING", 1, 2),
    ("PSETEX", 4, 4),
    ("PSUBSCRIBE", 2, ANY),
    ("PTTL", 2, 2),
    ("PUBLISH", 3, 3),
    ("PUBSUB", 2, ANY),
    ("PUNSUBSCRIBE", 1, ANY),
    ("QUIT", 1, ANY),
    ("RANDOMKEY", 1, 1),
    ("RENAME", 3, 3),
    ("RENAMENX", 3, 3),
    ("RESET", 1, 1),
    ("RESTORE", 4, ANY),
    ("RPOP", 2, 3),
    ("RPOPLPUSH", 3, 3),
    ("RPUSH", 3, ANY),
    ("RPUSHX", 3, ANY),
    ("SADD", 3, ANY),
    ("SAVE", 1, 1),
    ("SCAN", 2, ANY),
    ("SCARD", 2, 2),
    ("SCRIPT", 2, ANY),
    ("SDIFF", 2, ANY),
    ("SDIFFSTORE", 3, ANY),
    ("SELECT", 2, 2),
    ("SET", 3, ANY),
    ("SETBIT", 4, 4),
    ("SETEX", 4, 4),
    ("SETNX", 3, 3),
    ("SETRANGE", 4, 4),
    ("SHUTDOWN", 1, 2),
    ("SINTER", 2, ANY),
    ("SINTERCARD", 3, ANY),
    ("SINTERSTORE", 3, ANY),
    ("SISMEMBER", 3, 3),
    ("SLOWLOG", 2, ANY),
    ("SMEMBERS", 2, 2),
    ("SMISMEMBER", 3, ANY),
    ("SMOVE", 4, 4),
    ("SORT", 2, ANY),
    ("SORT_RO", 2, ANY),
    ("SPOP", 2, 3),
    ("SRANDMEMBER", 2, 3),
    ("SREM", 3, ANY),
    ("SSCAN", 3, ANY),
    ("STRLEN", 2, 2),
    ("SUBSCRIBE", 2, ANY),
    ("SUBSTR", 4, 4),
    ("SUNION", 2, ANY),
    ("SUNIONSTORE", 3, ANY),
    ("SWAPDB", 3, 3),
    ("TIME", 1, 1),
    ("TOUCH", 2, ANY),
    ("TTL", 2, 2),
    ("TYPE", 2, 2),
    ("UNLINK", 2, ANY),
    ("UNSUBSCRIBE", 1, ANY),
    ("UNWATCH", 1, 1),
    ("WAIT", 3, 3),
    ("WAITAOF", 4, 4),
    ("WATCH", 2, ANY),
    ("XACK", 4, ANY),
    ("XADD", 5, ANY),
    ("XAUTOCLAIM", 6, ANY),
    ("XCLAIM", 6, ANY),
    ("XDEL", 3, ANY),
    ("XGROUP", 2, ANY),
    ("XINFO", 2, ANY),
    ("XLEN", 2, 2),
    ("XPENDING", 3, ANY),
    ("XRANGE", 4, ANY),
    ("XREAD", 4, ANY),
    ("XREADGROUP", 7, ANY),
    ("XREVRANGE", 4, ANY),
    ("XSETID", 3, ANY),
    ("XTRIM", 4, ANY),
    ("ZADD", 4, ANY),
    ("ZCARD", 2, 2),
    ("ZCOUNT", 4, 4),
    ("ZDIFF", 3, ANY),
    ("ZDIFFSTORE", 4, ANY),
    ("ZINCRBY", 4, 4),
    ("ZINTER", 3, ANY),
    ("ZINTERCARD", 3, ANY),
    ("ZINTERSTORE", 4, ANY),
    ("ZLEXCOUNT", 4, 4),
    ("ZMPOP", 4, ANY),
    ("ZMSCORE", 3, ANY),
    ("ZPOPMAX", 2, 3),
    ("ZPOPMIN", 2, 3),
    ("ZRANDMEMBER", 2, ANY),
    ("ZRANGE", 4, ANY),
    ("ZRANGEBYLEX", 4, ANY),
    ("ZRANGEBYSCORE", 4, ANY),
    ("ZRANGESTORE", 5, ANY),
    ("ZRANK", 3, 4),
    ("ZREM", 3, ANY),
    ("ZREMRANGEBYLEX", 4, 4),
    ("ZREMRANGEBYRANK", 4, 4),
    ("ZREMRANGEBYSCORE", 4, 4),
    ("ZREVRANGE", 4, ANY),
    ("ZREVRANGEBYLEX", 4, ANY),
    ("ZREVRANGEBYSCORE", 4, ANY),
    ("ZREVRANK", 3, 4),
    ("ZSCAN", 3, ANY),
    ("ZSCORE", 3, 3),
    ("ZUNION", 3, ANY),
    ("ZUNIONSTORE", 4, ANY),
];

/// Number of commands.
#[cfg(test)]
pub(super) fn count() -> usize {
    COMMANDS.len()
}

/// `(min, max)` argument counts for `name` (uppercase), if it exists.
pub(super) fn arity_of(name: &[u8]) -> Option<(usize, usize)> {
    let name = std::str::from_utf8(name).ok()?;
    COMMANDS
        .binary_search_by(|(n, _, _)| n.cmp(&name))
        .ok()
        .map(|i| (COMMANDS[i].1, COMMANDS[i].2))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn table_is_sorted() {
        assert!(COMMANDS.windows(2).all(|w| w[0].0 < w[1].0));
    }

    /// `redis.call` finds commands through the metadata.
    #[test]
    fn every_command_has_metadata() {
        for (name, _, _) in COMMANDS {
            assert!(
                super::super::introspect::find(name.as_bytes()).is_some(),
                "{name}"
            );
        }
    }

    /// Every command the dispatcher matches on must be in the table, with
    /// the same argument counts.
    #[test]
    fn table_matches_the_dispatcher() {
        let src = include_str!("mod.rs");
        let mut checked = 0;
        for line in src.lines() {
            let line = line.trim();
            let Some((names, rest)) = line.split_once("=>") else {
                continue;
            };
            // Only plain `b"NAME" =>` arms; guarded arms are not commands.
            if !names.trim_start().starts_with("b\"") || names.contains(" if ") {
                continue;
            }
            let rest = rest.trim_start();
            let rest = rest.strip_prefix("return Outcome::Reply(").unwrap_or(rest);
            let rest = rest.strip_prefix("Some(").unwrap_or(rest);
            let arity = rest.strip_prefix("arity(a, ").map(|r| {
                let mut it = r.split([',', ')']).map(str::trim);
                let lo: usize = it.next().unwrap().parse().unwrap();
                let hi = match it.next().unwrap() {
                    "ANY" => ANY,
                    n => n.parse().unwrap(),
                };
                (lo, hi)
            });
            for name in names.split('|') {
                let name = name.trim().trim_start_matches("b\"").trim_end_matches('"');
                if name == "EX" || name == "PX" {
                    continue; // SET options, not commands
                }
                let entry = arity_of(name.as_bytes());
                assert!(entry.is_some(), "{name} missing from the command table");
                if let Some(arity) = arity {
                    assert_eq!(entry, Some(arity), "{name} arity differs");
                }
                checked += 1;
            }
        }
        assert!(checked > 100, "parsed only {checked} commands");
    }
}
