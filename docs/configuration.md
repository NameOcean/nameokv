# Configuration reference

```bash
nameokv-server [config-file | -] [--directive value ...]
```

NameoKV reads a config file in the reference server's syntax (`-` reads it
from standard input), then applies the command-line options, which win. Every
directive works both ways: `port 6380` in the file is `--port 6380` on the
command line. Without a file, the defaults below apply.

Two ready-made files ship in [packaging/](../packaging): `nameokv.conf` for a
server (localhost, RDB and AOF on, data in `/var/lib/nameokv`) and
`docker.conf`, used by the container image (all interfaces, data in `/data`).

## Directives

"Runtime" means `CONFIG SET` changes it on a running server; the others are
read at startup only (`CONFIG SET` answers `can't set immutable config`).

### Network and clients

| Directive | Default | Runtime | |
|---|---|---|---|
| `bind <addr> ...` | `127.0.0.1` | no | Addresses to listen on. A leading `-` makes one optional (`-::1`: listen on IPv6 loopback if there is one). `*` and `::*` mean every IPv4 / IPv6 interface. |
| `port <n>` | `6379` | no | TCP port. `0` listens on no plain TCP port, only on `tls-port` and `unixsocket` (startup stops if none is set). |
| `unixsocket <path>` | none | no | Also listen on this unix socket, served by the same connection threads as TCP clients. A socket file left behind by a server that is gone is replaced; one that still answers, or a file that isn't a socket, stops startup. The file is removed when the server exits (`SHUTDOWN` included). The directory must exist and be writable (under systemd, `RuntimeDirectory=`). Clients on it are local for `protected-mode`, and `CLIENT LIST` shows them as `addr=<path>:0 laddr=<path>:0 flags=U`. |
| `unixsocketperm <octal>` | `0` | no | Permissions of the socket file, set right after it's made (`770`: owner and group may connect). `0` leaves them to the umask. |
| `unixsocketgroup <group>` | none | no | Group of the socket file, by name or number, set right after it's made (as in Valkey 8.1). With `unixsocketperm 770`, members of that group may connect, e.g. a web server's group. A group that doesn't exist stops startup. |
| `connection-threads <n>` | `0` | no | Threads serving clients. Each runs its own event loop, and a connection stays on the thread it was given (round-robin) for its whole life; on Linux each thread is pinned to one CPU. `0` means one per CPU the process may run on, so `taskset -c 0-7` gives 8. |
| `protected-mode yes\|no` | `yes` | yes | Without a password, refuse clients that aren't on loopback (`-DENIED`). |
| `requirepass <password>` | none | yes | Clients must `AUTH <password>` (or `AUTH default <password>`, `HELLO … AUTH default <password>`). `""` turns it off. |
| `maxclients <n>` | `10000` | yes | Further connections get an error and are closed. |
| `timeout <seconds>` | `0` | yes | Close clients idle this long; `0` never. Subscribers and blocked clients are exempt. |

### Users and TLS

How to use these: [security.md](security.md).

| Directive | Default | Runtime | |
|---|---|---|---|
| `user <name> <rule> ...` | none | `ACL SETUSER` | An ACL user, one line each. |
| `aclfile <path>` | none | no | Keep the users in this file instead (`ACL LOAD`, `ACL SAVE`). It must exist. With `user` lines as well, startup stops. |
| `acl-pubsub-default <d>` | `resetchannels` | yes | Pub/sub channels of new users: none, or all with `allchannels`. |
| `acllog-max-len <n>` | `128` | yes | Entries `ACL LOG` keeps. |
| `tls-port <n>` | `0` | no | TCP port for TLS connections; `0` none. |
| `tls-cert-file <path>`, `tls-key-file <path>` | none | yes | The server's certificate (chain) and its key, PEM, the key not encrypted. Setting any `tls-` directive at run time reads all the files again. |
| `tls-auth-clients yes\|no\|optional` | `yes` | yes | Whether clients must show a certificate. |
| `tls-ca-cert-file <path>`, `tls-ca-cert-dir <path>` | none | yes | Authorities that sign the clients' certificates; needed unless `tls-auth-clients no`. |
| `tls-protocols <list>` | both | yes | `"TLSv1.2 TLSv1.3"`, or one of them. Older versions aren't supported and stop startup. |
| `tls-ciphersuites <list>` | all | yes | TLS 1.3 suites, `:` between them. |

### Data and persistence

| Directive | Default | Runtime | |
|---|---|---|---|
| `databases <n>` | `16` | no | Number of databases (`SELECT 0` to `n-1`). |
| `dir <path>` | `.` | no | Working directory: the RDB file and the AOF directory live here. Must exist. |
| `dbfilename <name>` | `dump.rdb` | no | Snapshot file name (no path). |
| `save <seconds> <changes> ...` | `3600 1 300 100 60 10000` | yes | Snapshot (`BGSAVE`) after `<seconds>` if at least `<changes>` writes happened. The first `save` line replaces the defaults and later lines add to them; `save ""` turns snapshots off. |
| `appendonly yes\|no` | `no` | no | Log every write to the append-only file. With it on, the AOF is loaded at startup instead of the RDB file. |
| `appendfsync always\|everysec\|no` | `everysec` | yes | When the AOF reaches the disk: before each reply (concurrent writers share one fsync), once a second, or when the OS decides. |
| `appenddirname <name>` | `appendonlydir` | no | AOF directory inside `dir`. |
| `appendfilename <name>` | `appendonly.aof` | no | Prefix of the AOF file names and the manifest. |

### Memory

| Directive | Default | Runtime | |
|---|---|---|---|
| `maxmemory <bytes>` | `0` | yes | Memory limit; `0` none. Takes units: `100mb`, `2gb`, `512k`. |
| `maxmemory-policy <policy>` | `noeviction` | yes | At the limit: `noeviction` (writes get `OOM`), `allkeys-lru`, `volatile-lru`, `allkeys-lfu`, `volatile-lfu`, `allkeys-random`, `volatile-random`, `volatile-ttl`. |
| `maxmemory-samples <n>` | `5` | yes | Keys sampled per database per eviction round (1 to 64). |
| `hash-max-listpack-entries <n>` | `512` | yes | A hash with more fields than this is stored as a hash table instead of packed. `hash-max-ziplist-entries` is the old name. |
| `hash-max-listpack-value <bytes>` | `64` | yes | Likewise for a field or value longer than this. `hash-max-ziplist-value` is the old name. |
| `set-max-intset-entries <n>` | `512` | yes | A set of integers stays a sorted integer array (`intset`) up to this many members. |
| `set-max-listpack-entries <n>` | `128` | yes | Other sets stay packed (`listpack`) up to this many members, |
| `set-max-listpack-value <bytes>` | `64` | yes | and while no member is longer than this; past either they become a hash table. |
| `zset-max-listpack-entries <n>` | `128` | yes | A sorted set stays packed up to this many members (`zset-max-ziplist-entries` is the old name), |
| `zset-max-listpack-value <bytes>` | `64` | yes | and while no member is longer than this (`zset-max-ziplist-value`); past either it becomes a tree (`OBJECT ENCODING` says `skiplist`, as upstream). |

A collection converts on the write that passes one of these limits and
never converts back; changing a limit affects later writes only. RDB files
and `DUMP` payloads keep the compact encodings in the reference server's
formats (listpack, intset), so they load in it as they are.

### Scripts, background work, diagnostics

| Directive | Default | Runtime | |
|---|---|---|---|
| `busy-reply-threshold <ms>` | `5000` | yes | Once a script has run this long, other clients get `BUSY` and `SCRIPT KILL` works. `lua-time-limit` is the old name. |
| `hz <n>` | `10` | yes | How often background work runs (expiring keys, closing idle clients, `save` rules), clamped to 1–500. |
| `slowlog-log-slower-than <µs>` | `10000` | yes | Log commands slower than this to `SLOWLOG`; `0` logs everything, `-1` nothing. `commandlog-execution-slower-than` (Valkey 8.1) is another name for it. |
| `slowlog-max-len <n>` | `128` | yes | Entries `SLOWLOG` keeps. `commandlog-slow-execution-max-len` is another name for it. |
| `notify-keyspace-events <flags>` | `""` | yes | Publish key changes to pub/sub (since 0.1.2). `K`: on `__keyspace@<db>__:<key>`, `E`: on `__keyevent@<db>__:<event>` (one of them is needed), plus the classes: `g` generic commands (`DEL`, `EXPIRE`, ...), `$` strings, `l` lists, `s` sets, `h` hashes, `z` sorted sets, `t` streams, `x` expired keys, `e` evicted keys, `A` all of these; and, not in `A`, `m` key misses, `n` new keys, `o` overwritten, `c` type changed. `Ex` is the usual choice for expiry. |
| `pidfile <path>` | none | no | Write the process id here. |
| `logfile <path>` | none | no | Log to this file; empty means standard error (what systemd and Docker expect). |
| `include <path>` | | | Read another file in place. A `*` in the file name reads every match in name order. Nests up to 16 deep. |

## File syntax

- One directive per line; names are case-insensitive; `#` starts a comment
  line.
- Arguments are separated by spaces. `"..."` quotes understand `\n \r \t \b
  \a \\ \"` and `\xHH`; `'...'` quotes only `\'`.
- An error is fatal and names the line, in the reference format:

  ```
  *** FATAL CONFIG FILE ERROR (NameoKV 0.1.0) ***
  Reading the configuration file, at line 3
  >>> 'port abc'
  argument couldn't be parsed into an integer
  ```

## Directives from the reference server

The reference server's own config file loads unchanged, and so do the
distributions' (Rocky/Fedora's `/etc/valkey/valkey.conf`, which sets
`unixsocket /run/valkey/valkey.sock`).

- **Accepted and ignored** (about 180): tuning knobs of the reference
  implementation with no equivalent here, such as the list encoding
  thresholds (`list-max-listpack-size`, ...), defragmentation, lazy freeing, I/O
  threads, replication and cluster timeouts, `loglevel`. They're listed once
  at startup so nothing is silently dropped; the full list is `IGNORED` in
  [conffile.rs](../crates/nameokv-server/src/conffile.rs).
- **Refused** (startup stops with a message): those whose silent omission
  would change who can connect or what clients see. `rename-command`,
  `tls-key-file-pass`, `tls-auth-clients-user` (other than `off`), `replicaof`, `slaveof`, `cluster-enabled yes`, `daemonize yes`, `loadmodule`. What to do instead:
  [migration.md](migration.md#2-check-the-configuration).

## Changing settings at run time

`CONFIG GET <pattern> ...` shows settings (glob patterns: `CONFIG GET max*`).
`CONFIG SET name value [name value ...]` changes the ones marked "Runtime"
above; all pairs are checked before any is applied, so a bad value changes
nothing. `CONFIG RESETSTAT` clears the counters in `INFO` and the slow log.

`CONFIG REWRITE` writes the current settings back into the config file the
server was started with:

- each directive replaces its first line in the file, and later duplicates
  become blank lines; comments and directives NameoKV ignores stay as they
  are;
- settings the file doesn't mention are appended under `# Generated by CONFIG
  REWRITE`, but only when they differ from the default;
- without a config file it answers `ERR The server is running without a
  config file`.

`INFO server` shows which file was loaded (`config_file`).
