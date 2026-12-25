# Migrating to NameoKV

NameoKV reads the reference server's data files and speaks its protocol, so
moving over means copying a file (or the keys) and pointing clients at a new
address. Nothing changes in the clients. Moving back works the same way.

Everything here was tried against the reference server 8.6. Files from
Redis 8.8-8.12 and Valkey 9 follow those servers' sources; check yours with
`scripts/rdb_compat.py` (see "From an RDB snapshot").

## 1. Check that your data fits

NameoKV refuses to start rather than load part of a file. These kinds of data
can't be loaded yet:

| Data | How to find it on the old server |
|---|---|
| Set members with their own TTL (Redis 8.12) | `INFO keyspace`: a `subexpiry=` count above 0 (it counts hashes with field TTLs too, which load) |
| Arrays (Redis 8.8+), roaring bitmaps (8.12), path hashes (Valkey 9.2) | `redis-cli --scan --type <type> \| head` |
| Stream entries given back with `XNACK` (Redis 8.8+) | `XPENDING`: entries no consumer owns |
| Server-side functions | `FUNCTION LIST` |
| Module data (vector sets, JSON, search, ...) | `MODULE LIST`, and `redis-cli --scan --type vectorset \| head` for vector sets |

If one of these turns up, startup stops with a message naming it and the
key (for example `unsupported in this version: set members with their own
TTL in key "sessions"`), and the file is left untouched.
Hash fields with their own TTL load, deadlines included (since 0.2). Set
member TTLs that have already passed are no obstacle: those members are
dropped while loading, as the old server would have expired them, and the
startup log counts them (as it counts hash fields that expired before
loading). Module data is no obstacle either
when it is empty (a module loaded but unused) or its module marks it as
safe to drop.

Also check the old server's commands against
[commands.md](commands.md): the usual gaps are `FUNCTION`/`FCALL`,
`CLIENT TRACKING` and `MONITOR`.

## 2. Check the configuration

Your existing config file works as it is:

```bash
nameokv-server /etc/redis/redis.conf
```

Directives NameoKV has no use for (memory-allocator tuning, defrag,
encoding thresholds, ...) are accepted and listed once at startup. Directives
whose silent omission would change who can connect or what clients see stop
startup with a message instead:

| Directive | What to do |
|---|---|
| `user`, `aclfile` | Work from 0.3.0 on; 0.2.0 and older stop at them. A rule naming a command NameoKV doesn't have (`docs/commands.md`) is accepted if the reference server has it. |
| `rename-command` | Not supported; remove it. |
| `tls-port` | Works from 0.3.0 on ([security.md](security.md#tls)); 0.2.0 and older stop at it. TLS 1.2 and 1.3 only, and the key must not be encrypted (`tls-key-file-pass`). |
| `replicaof`, `cluster-enabled yes` | No replication or cluster mode yet. |
| `notify-keyspace-events` | Works from 0.1.2 on; 0.1.1 and older stop at a non-empty value, so remove it there. |
| `daemonize yes` | Run it under systemd or another service manager ([nameokv.service](../packaging/nameokv.service)). |
| `loadmodule` | Modules aren't supported. |

The full list of directives is in [configuration.md](configuration.md).

## 3. Move the data

Pick one of three ways. All of them keep TTLs, every database, and every
encoding (listpack, intset, quicklist, ziplist, LZF-compressed strings).

### From an RDB snapshot

The simplest. Downtime is the time to save, copy and load.

```bash
# on the old server: stop writes (or the clients), then
redis-cli SAVE
cp /var/lib/redis/dump.rdb /var/lib/nameokv/dump.rdb
# start NameoKV with --dir pointing there
nameokv-server --dir /var/lib/nameokv
```

RDB versions 1 to 17 load (`REDIS0001` to `REDIS0017`: servers from 2.x to
Redis 8.12), and so do Valkey 9's `VALKEY080` (9.0, 9.1) and `VALKEY081`
(9.2). A Valkey 9.2 file saved with `rdbcompression lz4` or `zstd` is
compressed as a whole and doesn't load: set `rdbcompression yes` on the old
server and `SAVE` again. The startup log says how many keys were read and
how many had already expired.

To check a server version against this one before moving, run its binary
through `scripts/rdb_compat.py`: it fills a scratch instance with every type
and encoding, saves, and compares every key NameoKV reads (from the file
and by `RESTORE` of `DUMP` payloads) with the old server's replies.

```bash
python3 scripts/rdb_compat.py /usr/bin/valkey-server --nameokv /usr/bin/nameokv-server
python3 scripts/rdb_compat.py --docker valkey/valkey:9.2 --nameokv /usr/bin/nameokv-server
```

A dump with keys in
database 20 needs `--databases 21` or more; NameoKV stops rather than drop them.

### From an AOF directory

If the old server runs with `appendonly yes`, stop it cleanly (`SHUTDOWN`),
copy the whole `appendonlydir` into NameoKV's `dir`, and start NameoKV with
`appendonly yes` and the same `appenddirname`/`appendfilename`. The manifest,
the base (RDB or AOF format) and the incremental files are read as they are.

A single-file AOF from before 7.0 (`appendonly.aof` directly in `dir`) is
moved into `appendonlydir` and given a manifest on the first start, as the
reference server does when it upgrades. The result loads in either server.

### Key by key, while the old server keeps running

`MIGRATE` runs on the old server and sends each key to NameoKV with
`RESTORE`. Copy everything with `COPY` (the source keeps its keys), per
database:

```bash
redis-cli -h old -n 0 --scan --count 1000 |
  xargs -d '\n' -n 100 sh -c 'redis-cli -h old -n 0 MIGRATE new 6379 "" 0 5000 COPY REPLACE KEYS "$@"' _
```

Add `AUTH <password>` before `KEYS` if NameoKV has `requirepass`. This is a
copy, not replication: a key changed on the old server after it was copied
keeps its old value on NameoKV. Run the copy once while the old server is
live, then stop writes, run it again (it overwrites with `REPLACE`) and switch
the clients. Keys with newlines in their names need a script instead of
`xargs`.

## 4. Verify

- `INFO keyspace` on both servers: the same `keys=` and `expires=` counts per
  database (keys that expired during the move aside).
- Spot checks with `TYPE`, `STRLEN`/`HLEN`/`LLEN`/`SCARD`/`ZCARD` and `TTL` on
  a sample of keys (`redis-cli --scan | shuf -n 100`).
- `INFO server` shows the NameoKV version and commit you're running.

## 5. Point the clients at NameoKV

Same protocol (RESP2 and RESP3), same port by default. Things that work
differently:

- **ACL users:** work from 0.3.0 on, with the same rules. Before that there
  is one password, and `AUTH user pass` works only for `default`.
- **Cluster or Sentinel clients:** connect to NameoKV as a single standalone
  server.
- **`WAIT`** returns 0 at once (no replicas), so code that requires a replica
  acknowledgement will see it fail.

## Going back

NameoKV writes RDB version 11 and the multi-part AOF, which the reference
server and Valkey load from 7.2 on. Copy `dump.rdb` or `appendonlydir`
back the same way. `MIGRATE` from NameoKV isn't available; use the snapshot.
