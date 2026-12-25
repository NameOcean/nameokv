#!/usr/bin/env python3
"""Sends the same commands to the reference server and to NameoKV and
compares the raw reply bytes, in RESP2 and in RESP3.

    python scripts/diff_replies.py <reference port> <nameokv port> compat/diff/streams.txt ...

A case file holds one command per line, split like a shell line (quotes
for spaces). `#` starts a comment, a blank line is ignored. Directives:

    @flush                 FLUSHALL on both
    @repeat N <command>    runs <command> N times, {i} replaced by 1..N
                           (replies not compared, only that both succeed)
    @shape <command>       compares only the reply's structure, not the
                           bytes (for replies holding times or fresh IDs)

Exits 1 and prints both replies for every difference. Needs nothing but
the standard library.
"""
import re
import shlex
import socket
import sys


class Conn:
    def __init__(self, port):
        self.s = socket.create_connection(("127.0.0.1", port))
        self.buf = b""

    def send(self, args):
        out = b"*%d\r\n" % len(args)
        for a in args:
            a = a.encode() if isinstance(a, str) else a
            out += b"$%d\r\n%s\r\n" % (len(a), a)
        self.s.sendall(out)

    def _line(self):
        while b"\r\n" not in self.buf:
            chunk = self.s.recv(65536)
            if not chunk:
                raise EOFError("connection closed")
            self.buf += chunk
        line, self.buf = self.buf.split(b"\r\n", 1)
        return line

    def _exact(self, n):
        while len(self.buf) < n + 2:
            chunk = self.s.recv(65536)
            if not chunk:
                raise EOFError("connection closed")
            self.buf += chunk
        data, self.buf = self.buf[:n], self.buf[n + 2:]
        return data

    def reply(self):
        """One whole reply, as its raw bytes."""
        line = self._line()
        kind, rest = line[:1], line[1:]
        raw = line + b"\r\n"
        if kind in b"$=!":
            n = int(rest)
            if n >= 0:
                raw += self._exact(n) + b"\r\n"
        elif kind in b"*~>":
            for _ in range(max(int(rest), 0)):
                raw += self.reply()
        elif kind == b"%":
            for _ in range(2 * int(rest)):
                raw += self.reply()
        return raw

    def call(self, args):
        self.send(args)
        return self.reply()


def shape(raw):
    """The reply with every number and bulk payload blanked out."""
    raw = re.sub(rb",[\d.]+\r\n", b",_\r\n", raw)  # RESP3 doubles
    return re.sub(rb"\$\d+\r\n[^\r]*\r\n", b"$_\r\n_\r\n", re.sub(rb":\d+", b":_", raw))


def run(ref_port, nk_port, files):
    failures = 0
    for proto in (2, 3):
        ref, nk = Conn(ref_port), Conn(nk_port)
        for c in (ref, nk):
            c.call(["HELLO", str(proto)])
            c.call(["FLUSHALL"])
        for path in files:
            for lineno, line in enumerate(open(path), 1):
                line = line.split(" #", 1)[0].strip()
                if not line or line.startswith("#"):
                    continue
                where = f"{path}:{lineno} RESP{proto}"
                if line == "@flush":
                    ref.call(["FLUSHALL"])
                    nk.call(["FLUSHALL"])
                    continue
                if line.startswith("@repeat "):
                    _, n, cmd = line.split(" ", 2)
                    for i in range(1, int(n) + 1):
                        args = shlex.split(cmd.replace("{i}", str(i)))
                        a, b = ref.call(args), nk.call(args)
                        if a.startswith(b"-") != b.startswith(b"-"):
                            print(f"{where}: {args}\n  ref: {a!r}\n  nk:  {b!r}")
                            failures += 1
                            break
                    continue
                compare_shape = line.startswith("@shape ")
                if compare_shape:
                    line = line[len("@shape "):]
                args = shlex.split(line)
                a, b = ref.call(args), nk.call(args)
                if compare_shape:
                    a, b = shape(a), shape(b)
                if a != b:
                    print(f"{where}: {line}\n  ref: {a!r}\n  nk:  {b!r}")
                    failures += 1
    print(f"{failures} difference(s)")
    return failures


if __name__ == "__main__":
    if len(sys.argv) < 4:
        sys.exit(__doc__)
    sys.exit(1 if run(int(sys.argv[1]), int(sys.argv[2]), sys.argv[3:]) else 0)
