# Exposing NameoKV to a network

By default the server listens on loopback only, and without a password it
refuses everyone else (`protected-mode`). To let other machines in, set a
password or users, and TLS if the network between them isn't yours alone.

## Users (ACL)

There is always the user `default`: `requirepass` is its password, and a
connection that hasn't sent `AUTH` acts as it. Further users have their own
password and may do only what their rules say. The rules are the reference
server's:

```
# in the config file
user shop on >a-long-password ~shop:* &shop:* +@all -@dangerous -@admin
user metrics on >another-one +info +ping
```

| Rule | |
|---|---|
| `on`, `off` | The user can log in or not. New users are `off`. |
| `>password`, `<password` | Add, remove a password. Only its SHA-256 is kept; `#<hash>` adds one by hash. |
| `nopass`, `resetpass` | Any password is right; no password is. |
| `+get`, `-get`, `+client\|id` | Allow, forbid a command or a subcommand. |
| `+@read`, `-@dangerous`, `+@all` | The same for a category (`ACL CAT` lists them, `ACL CAT <category>` its commands). |
| `~pattern` | Keys the user may read and write. `%R~pattern` read only, `%W~pattern` write only, `~*` all. |
| `&pattern` | Pub/sub channels. New users have none (`acl-pubsub-default allchannels` gives them all). |
| `(...)` | A selector: another set of commands, keys and channels, enough by itself. |
| `reset`, `resetkeys`, `resetchannels`, `clearselectors` | Start over. |

Rules apply left to right, so `+@all -@dangerous` is not `-@dangerous +@all`.
`ACL DRYRUN <user> <command> ...` says whether a user may run a command
without running it, and `ACL LOG` shows what was refused, failed logins
included.

**Where users are kept.** Either as `user` lines in the config file
(`CONFIG REWRITE` writes the ones changed with `ACL SETUSER`), or in a file
of their own named by `aclfile` (`ACL SAVE` writes it, `ACL LOAD` reads it
again; a file with a mistake changes nothing). Not both: startup stops.
Users made with `ACL SETUSER` and kept in neither are gone after a restart
or an [upgrade](upgrades.md), and an upgrade closes their connections.

A `user default ...` line replaces what `requirepass` says. An ACL file
without one leaves `requirepass` in force (the reference server would let
anyone in without a password).

**Changes reach open connections.** The next command follows the new rules,
in a queued `MULTI` and in scripts too. Deleting a user closes their
connections, and subscribers who may no longer listen are closed. A command
already waiting (`BLPOP`) finishes under the old rules.

Scripts run with the permissions of whoever calls them. `EVAL` also needs
the right to the keys given as `KEYS`.

## TLS

```
port 0
tls-port 6379
tls-cert-file /etc/nameokv/tls/server.crt
tls-key-file /etc/nameokv/tls/server.key
tls-auth-clients no
```

- `tls-port` is a port of its own next to `port`; `port 0` turns plain
  connections off. Both follow `bind`.
- The certificate file is PEM, with the intermediate certificates after the
  server's own. The key is PEM and not encrypted (`tls-key-file-pass` stops
  startup); make it readable by the server's user only.
- **`tls-auth-clients` is `yes` unless you say otherwise**, as in the
  reference server: clients need a certificate signed by
  `tls-ca-cert-file` (or one in `tls-ca-cert-dir`). `no` asks for none,
  `optional` checks one if it is shown. A client certificate only lets the
  client connect; who it is still comes from `AUTH`.
- TLS 1.2 and 1.3 (`tls-protocols`). `tls-ciphersuites` picks among the
  three TLS 1.3 suites. `tls-ciphers` (TLS 1.2) is ignored: only modern
  suites with forward secrecy are there to begin with.

**New certificates** without a restart, for connections made from then on:

```bash
redis-cli CONFIG SET tls-cert-file /etc/nameokv/tls/server.crt tls-key-file /etc/nameokv/tls/server.key
```

The same paths again read the files again, so this is the renewal hook for
certbot and the like. If the files don't work (a key that doesn't match),
the answer says why and the old certificate stays. Give both settings in
one command when both files have new names.

**Upgrades** close TLS connections between commands and the clients
reconnect; see [upgrades.md](upgrades.md).

What it costs, measured on an Apple laptop with `GET`s pipelined by 16:
server CPU per request is about 7% higher with TLS and about 11% higher for
a user with rules. The default user costs nothing extra.
