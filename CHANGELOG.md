# Changelog

All notable changes to NameoKV. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[Semantic Versioning](https://semver.org/). A release is made by tagging
`vX.Y.Z`; the release notes are the matching section below.

## [Unreleased]

### Changed

- An upgrade in place carries the Lua script cache over, so `EVALSHA` doesn't
  answer `NOSCRIPT` afterwards. Both versions must have this: the upgrade from
  0.3.0 still starts with an empty cache.
- `redis.error_reply('MY error')` in a script replies `MY error`, as Redis does:
  only a message of one word gets `ERR` in front.

### Fixed

- `INFO commandstats`, `errorstats`, `total_commands_processed` and the slow
  log left out the commands run by `EXEC` and by scripts. They count now as in
  Redis, each under its own name. A failed `EXEC` counts as failed, not as
  rejected.
- With `slowlog-log-slower-than 0`, a command refused inside `MULTI` closed the
  connection. Refused commands aren't in the slow log any more.
- `CLIENT UNPAUSE` (or a `CLIENT PAUSE` in another mode) during an upgrade in
  place lifted the pause that holds writes while the data goes over: a write
  let through then was acknowledged and missing in the new process.

## [0.3.0] - 2026-12-28

### Upgrading

- From 0.2.0: `systemctl reload nameokv`, without downtime. Nothing in the
  config has to change.
- Going back to 0.2.0 after using what is new here: take `user`, `aclfile`
  and `tls-port` out of the config first, since 0.2.0 stops at them (`CONFIG
  REWRITE` writes `user` lines once there are users).

### Added

- **ACL users**: `ACL SETUSER`, `GETUSER`, `DELUSER`, `LIST`, `USERS`,
  `WHOAMI`, `CAT`, `LOG`, `LOAD`, `SAVE`, `GENPASS`, `DRYRUN`, with the
  reference server's rules: passwords, commands and categories, keys (`~`,
  `%R~`, `%W~`), channels (`&`) and selectors. Users live in `user` lines
  (`CONFIG REWRITE` writes them) or in an `aclfile`; `acl-pubsub-default` and
  `acllog-max-len` work. Permissions are checked for every command, again when
  `EXEC` runs a queued one, and for what a script calls
  (`redis.acl_check_cmd` answers truthfully now). `AUTH` and `HELLO` take any
  user, `CLIENT LIST` shows it, `CLIENT KILL USER` finds it, and `INFO stats`
  counts refusals (`acl_access_denied_*`). Compared with Redis 8.6
  (`compat/diff/acl.txt`), key permissions for 230 command forms included.
- **TLS** (`tls-port`): TLS 1.2 and 1.3 with rustls, client certificates
  (`tls-auth-clients`, `yes` by default as upstream), and new certificates with
  `CONFIG SET tls-cert-file ... tls-key-file ...` while running. An upgrade in
  place closes TLS connections between commands, because a session's keys
  can't go to another process; the clients reconnect to the new one.
- docs/security.md: setting up users and TLS.

### Changed

- `requirepass` is the default user's password, as upstream, so `ACL SETUSER
  default` changes it too. Passwords are compared by their SHA-256.

### Fixed

- `XREADGROUP` with a group or consumer called `streams` (in any case) took
  that word for the `STREAMS` keyword, locked the wrong keys, and dropped the
  connection.
- A connection closed by `CLIENT KILL` could still run commands that arrived
  at the same moment. Nothing runs once the kill has been answered.

## [0.2.0] - 2026-12-24

### Upgrading

- From 0.2.0 on, `systemctl reload nameokv` upgrades in place without
  downtime (docs/upgrades.md). The packaged unit is now `Type=notify`
  with `ExecReload`, so moving to 0.2.0 takes one last restart: install
  the 0.2.0 binary, then the new unit, `systemctl daemon-reload`,
  `systemctl restart nameokv`. Don't `reload` a server older than 0.2.0:
  `SIGUSR2` stops it. An older binary under the new unit doesn't report
  ready, so its start times out.

### Added

- **Upgrades without downtime** (`systemctl reload nameokv`, or `SIGUSR2`):
  the server starts the binary now at its path and hands it the listening
  sockets, the data and every open connection. The connections keep their
  database, authentication, protocol, name, `MULTI` / `WATCH` state,
  subscriptions, and commands not yet run. Clients see no refused or closed
  connection, and writes wait only while the data moves over (a snapshot
  written and loaded; reads go on). If the new binary can't start, the old
  one serves on. The unit file is now `Type=notify` (`READY=1` once the data
  is loaded) with `NotifyAccess=all` and `ExecReload=`: install the new
  binary before the new unit, and restart once. See docs/upgrades.md.
  Tested under load (`tests/upgrade.rs`: persistent and new connections,
  `WATCH`/`MULTI`/`EXEC`, `BLPOP`, three upgrades in a row, with RDB, with
  AOF, and without persistence; 300 runs in a row on Linux), and with
  `systemctl reload` in the release workflow.

- **Hash field TTLs** (Redis 7.4): `HEXPIRE`, `HPEXPIRE`, `HEXPIREAT`,
  `HPEXPIREAT` (with `NX`/`XX`/`GT`/`LT`), `HTTL`, `HPTTL`,
  `HEXPIRETIME`, `HPEXPIRETIME`, `HPERSIST`, and the deadline options of
  `HSETEX` (`EX`, `PX`, `EXAT`, `PXAT`, `KEEPTTL`) and `HGETEX`. Expired
  fields disappear when the hash is next used and in the background
  (`hexpired` events; the hash goes with its last field), `HSET` drops a
  field's deadline and `HINCRBY` keeps it, as in the reference server.
  `INFO keyspace` reports `subexpiry`, `INFO stats` `expired_subkeys`.
  Replies and keyspace events were compared with Redis 8.6
  (`compat/diff/hashttl.txt`, `compat/diff/events.txt`).
- **`SORT` and `SORT_RO`**: lists, sets and sorted sets, as numbers or
  `ALPHA`, `ASC`/`DESC`, `LIMIT`, `BY` and `GET` patterns (string keys
  and hash fields with `->`, `#`, `BY nosort`), `STORE` as a list
  (`sortstore` event). `ALPHA` compares bytes, as the reference server
  does in the C locale (it uses the locale's collation); a set under
  `BY nosort` comes sorted alphabetically, as the reference server does
  for `STORE` and scripts. Compared with Redis 8.6
  (`compat/diff/sort.txt`).
- **GEO commands**: `GEOADD` (`NX`, `XX`, `CH`), `GEOPOS`, `GEODIST`,
  `GEOHASH`, `GEOSEARCH`, `GEOSEARCHSTORE` (`STOREDIST`), and the older
  `GEORADIUS`, `GEORADIUSBYMEMBER` and their `_RO` forms, with `BYRADIUS`
  and `BYBOX`, `COUNT` (`ANY`), `ASC`/`DESC`, `WITHCOORD`, `WITHDIST`,
  `WITHHASH`, `STORE`. A port of the reference server's geohash code: the
  same 52-bit scores, the same members found in the same order (unsorted
  replies included), the same distances. Compared with Redis 8.6 on
  random points and searches, and in `compat/diff/geo.txt`.
- RDB files and `DUMP` payloads with live field TTLs load (Redis 7.4+
  types 24 and 25, Valkey 9's hashes); they stopped startup before. A file
  NameoKV saves while some field has a deadline is `REDIS0012`, which
  Redis 7.4 and later read; without field deadlines it stays `REDIS0011`.
  Checked both ways with Redis 8.6 (`scripts/rdb_compat.py`). The AOF logs
  relative field deadlines as absolute ones.

### Changed

- A key with a TTL takes 70 bytes less: the expiry index keeps 8 bytes
  a key (deadline in ms and the top of the key's hash, finding the key
  again through the table) instead of a copy of the key. Laptop, 2M
  string keys with 32-byte values and `EX`: 193.5 -> 123.0 B/key of
  `used_memory` (Redis 8.6 108.1); keys without a TTL unchanged. On the
  Linux build (10M keys): 215 -> 128 bytes of RSS a key, Redis 8.12 126.
  See docs/benchmarks.md.

### Fixed

- Doubles in replies (`ZSCORE`, `WITHSCORES`, `ZINCRBY`, ...) are written
  as the reference server writes them: `1e-7`, `1.5e+300` and
  `5e+18` instead of long runs of zeros, and the digits of its Grisu2
  where they are not the shortest (`1.2345e21` is
  `1234499999999999900000`). Compared with Redis 8.6 on 400,000 random
  doubles.

## [0.1.3] - 2026-12-19

### Added

- `unixsocketgroup` (Valkey 8.1): the socket file is given to this group,
  by name or number, right after it's made, so a web server's group can
  connect with `unixsocketperm 770`. It stopped startup before; a group
  that doesn't exist still does.
- **`LCS`** (`LEN`, `IDX`, `MINMATCHLEN`, `WITHMATCHLEN`), with the same
  matches and ranges as the reference server.
- **Redis 8.4's string commands**: `DIGEST` (the XXH3 hash of a value),
  `DELEX` (delete only if the value or its digest matches, or doesn't),
  `MSETEX` (set several keys with one expiry, all or none with `NX`/`XX`),
  and `SET`'s `IFEQ`, `IFNE`, `IFDEQ` and `IFDNE` conditions. Replies and
  keyspace events were compared with Redis 8.6
  (`compat/diff/strings.txt`, `compat/diff/events.txt`).

### Fixed

- `SET` reads its options as the reference server does: an option given
  twice counts once with its last value (`EX 10 EX 20` was a syntax
  error), and an expiry's number is checked after the other options, so
  `SET k v EX abc FOO` is a syntax error as there.

## [0.1.2] - 2026-12-17

### Added

- **Keyspace notifications** (`notify-keyspace-events`, in the config file
  and with `CONFIG SET`): key changes, expiry and eviction are published on
  `__keyspace@<db>__:<key>` and `__keyevent@<db>__:<event>`. All of Redis
  8.6's classes work, including key misses (`m`), new keys (`n`),
  overwrites (`o`) and type changes (`c`); each command's events and their
  order were compared with it (`scripts/diff_events.py`). A non-empty value
  stopped startup before.
- **RDB files and `DUMP` payloads of Redis 7.4-8.12 and Valkey 9 load**
  (RDB 12-17, `VALKEY080` and `VALKEY081`; 13 was the newest before).
  New in them and read now: hashes that had field TTLs (Redis types
  22-25, Valkey's 22), sets with member TTLs (Redis 8.12, types 34-35),
  streams of Redis 8.6 and 8.8 (types 26-27), Redis 8.10 template hashes
  (types 29-32 and their template records), the no-evict mark and
  ignorable module metadata of a key, Valkey's slot import records, and
  the shorter listpack back-lengths Redis 8.8-8.10 wrote. Type codes past
  21 mean different things in the two servers' files; the magic (or the
  `DUMP` version: 80 and up is Valkey) decides. Fields and members whose
  own TTL has passed are dropped while loading. What NameoKV can't hold
  yet stops the load with a message naming the key: a live field or
  member TTL, arrays, roaring bitmaps, path hashes, entries given back
  with `XNACK`, module metadata that can't be dropped, non-empty module
  data (naming the module), Valkey's whole-file compression. `RESTORE`
  replies `ERR unsupported in this version: ...` for those, and accepts
  a zero checksum as Redis 8 does. An AOF base with a `VALKEY` preamble
  loads too. `scripts/rdb_compat.py` checks a server's dump and `DUMP`
  payloads key by key against NameoKV.
- **Unix socket listener** (`unixsocket`, `unixsocketperm`). The server
  listens on the socket next to TCP (`port 0`: on the socket only), with
  the same connection threads. A stale socket file is replaced at start,
  `unixsocketperm` (octal) is applied after binding, and the file goes
  away at exit, `SHUTDOWN` included. Socket clients are local for
  protected mode and show as `addr=<path>:0 laddr=<path>:0 flags=U`, as in
  the reference server; `CONFIG GET` and `CONFIG REWRITE` know both
  directives. The stock Rocky/Fedora `/etc/valkey/valkey.conf` starts
  unchanged (it sets `unixsocket /run/valkey/valkey.sock`), and
  Nextcloud/ownCloud's default socket setup works.
- Valkey 8.1's `commandlog-execution-slower-than` and
  `commandlog-slow-execution-max-len` are read as the slow log settings;
  its other `commandlog-*` knobs, `rdb-version-check` and
  `dual-channel-replication-enabled` are accepted and ignored.

### Changed

- **Less memory per string key.** Keys and string values of up to 15
  bytes are stored inline instead of in their own allocations, and hash
  table slot arrays grow by half instead of doubling. 2M keys with 32 B
  values: 122 -> 103 bytes per key by `used_memory` (Redis 94); with 8 B
  values 98 -> 71 (Redis 62). No measurable cost in speed.
- **`SAVE` is parallel.** Each stripe is encoded and checksummed on one
  of up to 8 threads and the CRCs are combined; the file is the same.
  3.0 GB with 25.3M keys: 18 s in 0.1.0, about 1 s now (Redis 8.6: 19.5
  s). `BGSAVE` and AOF rewrites use the same writer; loading checksums on
  4 threads.
- **One hot key is no longer a bottleneck.** A command that finds its
  key's stripe busy queues for the thread holding it, which runs the
  queue before letting go, instead of sleeping on the lock. Pipelined
  SADD/SISMEMBER on one key went from 0.53-0.65M to 1.3-1.5M ops/s on a
  laptop (Redis with 8 I/O threads 1.4-1.5M), ZADD from 0.28M to 0.80M
  (Redis 0.42-0.48M).
- **`BGSAVE` no longer stops clients.** It copied the whole keyspace
  under the lock first (3.9 s for 25M keys on a laptop); now the snapshot
  shares the data and a stripe is copied only when it is changed before
  being written out (~5 ms for one stripe at that size). Automatic
  snapshots (`save` rules) and AOF rewrites work the same way. An unused
  database takes less memory than before.

### Fixed

- **Moving an element onto its own key keeps the key's TTL.** `RPOPLPUSH`,
  `LMOVE` and their blocking forms on a list of one element, and `SMOVE` on
  a set of one, deleted and recreated the key, which lost its TTL.
- **Keyspace hits and misses count inside `EXEC` and scripts**, as in the
  reference server; only commands sent on their own did.
- **A push right after a blocked client left is no longer lost.** When a
  client waiting in `BLPOP` and the like closed its connection or was
  killed, an element pushed within the next moment could still be handed
  to it: 9% of the time on an idle laptop, most of the time on a busy one
  (Redis: never). The server now checks the connection before it pops for
  it. Found by the RPC part of the soak test.
- **A stream consumer with an empty name no longer makes the saved file
  unreadable.** `XREADGROUP GROUP g ""` is allowed, but with an entry
  pending for such a consumer the RDB file or AOF base was refused as
  corrupt at the next start, and so was `RESTORE` of the key. Files
  written by earlier versions load. Found by fuzzing.
- **A file naming a high database no longer takes memory before it is
  refused.** Loading an RDB file or AOF base created every database up to
  the highest one in it, some 50 KB each, and only then compared with
  `databases`; a damaged file of 27 KB took 720 MB (found by fuzzing). It
  stops at the first such key now, with the same advice.
- **`SHUTDOWN` removes the pid file.** Only a signal did; the command
  exited without it.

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

[Unreleased]: https://github.com/NameOcean/nameokv/compare/v0.3.0...HEAD
[0.3.0]: https://github.com/NameOcean/nameokv/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/NameOcean/nameokv/compare/v0.1.3...v0.2.0
[0.1.3]: https://github.com/NameOcean/nameokv/compare/v0.1.2...v0.1.3
[0.1.2]: https://github.com/NameOcean/nameokv/compare/v0.1.1...v0.1.2
[0.1.1]: https://github.com/NameOcean/nameokv/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/NameOcean/nameokv/releases/tag/v0.1.0
