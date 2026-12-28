# Upgrading without downtime

A running NameoKV can hand over to a new binary in place: the listening
sockets, the data and every open client connection go to the new process
(except TLS connections, [below](#tls-connections)).
Clients see no refused connection and no closed one, and no acknowledged
write is lost. Writes wait while the data moves over (milliseconds for a
small cache, a few seconds for gigabytes); reads go on.

```bash
sudo install -m 755 nameokv-server /usr/local/bin/   # the new version
sudo systemctl reload nameokv                         # SIGUSR2
```

Without systemd, send `SIGUSR2` to the server process yourself. The
server starts the file it was started from (the same path, so whatever is
there now) with the same arguments and config file. A changed config file
takes effect, except that `bind`, `port` and `unixsocket` changes apply only
to sockets the old process didn't already have open. The process id
changes; `INFO server` shows the new `process_id` and `nameokv_git_sha1`.
Once those have changed, the upgrade is finished.

## What happens

1. The old process starts the new binary and passes it the listening
   sockets and a control socket. The new one reads its config, takes the
   sockets it still listens on, and says it is ready. Until then nothing has
   changed. If the new binary can't start (a bad config, a binary that
   doesn't run), the old process logs `upgrade: given up, serving on: ...`
   and goes on as before.
2. The old process stops accepting. New connections wait in the kernel's
   listen queue; they aren't refused. It pauses writes, as `CLIENT PAUSE
   WRITE` does: commands that change data wait, and reads are answered.
   Once the writes already running have finished, it flushes the AOF and
   writes a snapshot. With `save` rules that is the regular snapshot
   (`dbfilename`), and it counts as a save. Without them it is a temporary
   file in `dir`, removed after loading.
3. The new process loads the snapshot, opens the AOF without replaying it
   (the AOF holds nothing the snapshot lacks, and new writes go on in the
   same file), and starts accepting.
4. The old process hands each connection over at a command boundary: the
   socket itself, plus the selected database, the user logged in, `HELLO`
   protocol, `CLIENT SETNAME` / `SETINFO`, `CLIENT NO-EVICT` / `NO-TOUCH`,
   an open `MULTI` with its queued commands, `WATCH`ed keys (a key that had
   already changed still makes `EXEC` fail), pub/sub subscriptions, and
   the input the client sent that hasn't run yet. That includes the writes
   held by the pause, which run in the new process. A client blocked in
   `BLPOP`, `XREAD BLOCK` and the like is unblocked unserved, and its
   command runs again in the new process. Its timeout starts again there.
5. The new process tells systemd it is the main process now
   (`MAINPID=`), and the old one exits without saving.

Pub/sub messages published before the pause are delivered by the old
process before the handover. `PUBLISH` is held by the pause like a write,
so none is lost in between.

What changes for a client: `CLIENT ID` (ids start again in the new
process), and the statistics of `INFO` and `CLIENT LIST` (connection age,
command counts). The Lua script cache goes over too when both versions
are newer than 0.3.0. From or to 0.3.0 and older it starts empty, as after a
restart: `EVALSHA` answers `NOSCRIPT` until the script is sent again, which
client libraries do by themselves outside pipelines and transactions. `SCRIPT
LOAD` and `SCRIPT FLUSH` wait like writes while the data goes over, and
`CLIENT UNPAUSE` doesn't end that wait. A connection that doesn't reach a command boundary within
30 seconds is closed: a script that runs on, or a client that doesn't read
its replies. If the new process dies after it has taken the data, the old
one exits with an error so that systemd restarts the service from its files.

`SIGTERM` during an upgrade stops it. Before the new process has the data,
the new process is killed and the old one shuts down as usual. After that,
the old one exits and the new one saves as it shuts down.

## TLS connections

The keys of a TLS session can't go to another process, so the old process
closes these connections, properly and between two commands: every reply to a
command that ran has been sent, and a command that didn't run gets none.
Clients connect again at once and wait in the listen queue until the new
process serves. Client libraries do that by themselves, but a command that was
on its way fails in those that don't retry, and a subscriber misses the
messages published before it is back. If that matters, connect it over the
unix socket or a plain port on a private network.

## ACL users

A connection goes on as the user it logged in as, with the rules the new
process read from its config or ACL file. Users that are in neither (made with
`ACL SETUSER` and not saved) don't exist there: their connections are closed.
Run `ACL SAVE` or `CONFIG REWRITE` first. The same happens on the way
back to 0.2.0, which has no users but `default`.

## systemd

The unit in [packaging/nameokv.service](../packaging/nameokv.service) has
what this needs:

```ini
Type=notify
NotifyAccess=all
ExecReload=/bin/kill -USR2 $MAINPID
```

`Type=notify` makes `systemctl start` return once the data is loaded and
the server answers. It needs a NameoKV that sends `READY=1`: the
release that brought upgrades in place, or a later one. Older binaries
never send it, so their start times out. `NotifyAccess=all`
lets the new process, which isn't the main process yet, tell systemd that
it is now (`MAINPID=`). Without it, systemd would take the old process's
exit for the end of the service and stop the new one.

Moving an installed service to this unit: install the new binary first,
then the new unit, `systemctl daemon-reload`, and restart once. Upgrades
after that are `systemctl reload`.

`TimeoutStartSec=` covers the load at start: the default 90 seconds is
enough for tens of millions of keys from an RDB file. Raise it for a large
AOF without an RDB preamble.

## Not covered

- Containers: the server is usually PID 1 there, and when PID 1 exits the
  container stops. Restart the container instead.
- A config read from standard input (`nameokv-server -`) can't be read
  again; `SIGUSR2` is refused with a log line.
- Windows: there is no `SIGUSR2` or descriptor passing.
- macOS works for development, but in testing a handed-over connection
  now and then read end-of-file right after the handover when other
  processes were opening and closing unix sockets at the same moment. The
  client then sees its connection closed, as on a restart. That was 1 run
  in about 50 of the test suite run in parallel, never in serial runs, and
  never in 300 parallel runs on Linux. The cause looks like the macOS
  kernel's handling of sockets in flight, but it isn't proven.
