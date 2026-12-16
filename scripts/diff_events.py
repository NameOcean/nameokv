#!/usr/bin/env python3
"""Runs the same commands on the reference server and on NameoKV with
keyspace notifications on, and compares the events each command publishes
(and their order).

    python scripts/diff_events.py <reference port> <nameokv port> compat/diff/events.txt ...
    python scripts/diff_events.py <port> --show compat/diff/events.txt     prints one server's events

A case file holds one command per line, split like a shell line (`\\xHH`
is a byte, for DUMP payloads). `#` starts a comment, a blank line is ignored. Directives:

    @flush            FLUSHALL on both
    @flags <flags>    CONFIG SET notify-keyspace-events (starts as KEAmnoc)
    @sleep <ms>       waits (for keys to expire); events seen meanwhile
                      are compared too
    @unordered <cmd>  compares the events as a set (for commands that
                      visit keys in hash order)

Exits 1 and prints both lists for every difference. Needs nothing but the
standard library, and changes `notify-keyspace-events` on both servers.
"""
import re
import shlex
import sys
import time

from diff_replies import Conn

END = "events-end"


class Server:
    def __init__(self, port):
        self.cmd = Conn(port)
        self.sub = Conn(port)
        # Its own connection: the one under test may be inside MULTI.
        self.mark = Conn(port)
        self.sub.call(["PSUBSCRIBE", "__key*__:*"])
        self.sub.call(["SUBSCRIBE", END])
        self.cmd.call(["FLUSHALL"])
        self.flags("KEAmnoc")

    def flags(self, flags):
        reply = self.cmd.call(["CONFIG", "SET", "notify-keyspace-events", flags])
        if not reply.startswith(b"+OK"):
            sys.exit(f"CONFIG SET notify-keyspace-events {flags}: {reply!r}")

    def events(self):
        """Everything published since the last call, as `channel payload`."""
        self.mark.call(["PUBLISH", END, ""])
        seen = []
        while True:
            # Array of bulk strings: every second line after the header.
            parts = self.sub.reply().split(b"\r\n")[2::2]
            if parts[0] == b"message":
                return seen
            seen.append(b" ".join(parts[2:4]).decode(errors="replace"))

    def run(self, args):
        reply = self.cmd.call(args)
        return reply, self.events()


def split(line):
    """The arguments of a case line, as bytes."""
    return [re.sub(rb"\\x([0-9a-f]{2})", lambda m: bytes([int(m[1], 16)]), a.encode())
            for a in shlex.split(line)]


def run(servers, files):
    failures = 0
    for path in files:
        for lineno, line in enumerate(open(path), 1):
            line = line.split(" #", 1)[0].strip()
            if not line or line.startswith("#"):
                continue
            if line == "@flush":
                for s in servers:
                    s.run(["FLUSHALL"])
                continue
            if line.startswith("@flags"):
                for s in servers:
                    s.flags(line[len("@flags"):].strip())
                continue
            key = list
            if line.startswith("@sleep "):
                time.sleep(int(line.split()[1]) / 1000)
                results = [(b"", s.events()) for s in servers]
            else:
                if line.startswith("@unordered "):
                    line, key = line[len("@unordered "):], sorted
                results = [s.run(split(line)) for s in servers]
            if len(servers) == 1:
                print(f"{line}\n    {results[0][0][:60]!r}")
                for e in results[0][1]:
                    print(f"    {e}")
            elif key(results[0][1]) != key(results[1][1]):
                failures += 1
                print(f"{path}:{lineno}: {line}")
                for name, (reply, events) in zip(("ref", "nk "), results):
                    print(f"  {name}: {reply[:80]!r}")
                    for e in events:
                        print(f"       {e}")
    for s in servers:
        s.flags("")
    if len(servers) == 2:
        print(f"{failures} difference(s)")
    return failures


if __name__ == "__main__":
    if len(sys.argv) < 4:
        sys.exit(__doc__)
    ports = [int(p) for p in sys.argv[1:3] if p != "--show"]
    sys.exit(1 if run([Server(p) for p in ports], sys.argv[3:]) else 0)
