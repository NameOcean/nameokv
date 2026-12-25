#!/usr/bin/env python3
"""Generates crates/nameokv-server/src/cmd/meta.rs from a running reference
server's COMMAND INFO / COMMAND DOCS replies, for the commands NameoKV
implements (the names in cmd/table.rs, plus the subcommands listed below).

Only interface facts are taken: arity, flags, key positions and whether
the command reads or writes those keys (for ACL), ACL categories, tips and
the docs group. The names of commands NameoKV lacks go into ABSENT, so that
ACL rules naming them load. Usage: gen_command_meta.py <port>
"""
import pathlib, re, socket, sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
SRC = ROOT / "crates/nameokv-server/src/cmd"

# Subcommands NameoKV implements, per container command.
SUBCOMMANDS = {
    "ACL": ["CAT", "DELUSER", "DRYRUN", "GENPASS", "GETUSER", "HELP", "LIST", "LOAD", "LOG",
            "SAVE", "SETUSER", "USERS", "WHOAMI"],
    "CLIENT": ["GETNAME", "GETREDIR", "HELP", "ID", "INFO", "KILL", "LIST", "NO-EVICT",
               "NO-TOUCH", "PAUSE", "SETINFO", "SETNAME", "UNBLOCK", "UNPAUSE"],
    "COMMAND": ["COUNT", "DOCS", "GETKEYS", "GETKEYSANDFLAGS", "HELP", "INFO", "LIST"],
    "CONFIG": ["GET", "HELP", "RESETSTAT", "REWRITE", "SET"],
    "MEMORY": ["DOCTOR", "HELP", "MALLOC-STATS", "PURGE", "STATS", "USAGE"],
    "OBJECT": ["ENCODING", "FREQ", "HELP", "IDLETIME", "REFCOUNT"],
    "PUBSUB": ["CHANNELS", "HELP", "NUMPAT", "NUMSUB"],
    "SCRIPT": ["EXISTS", "FLUSH", "HELP", "KILL", "LOAD"],
    "SLOWLOG": ["GET", "HELP", "LEN", "RESET"],
    "XGROUP": ["CREATE", "CREATECONSUMER", "DELCONSUMER", "DESTROY", "HELP", "SETID"],
    "XINFO": ["CONSUMERS", "GROUPS", "HELP", "STREAM"],
}


class Conn:
    def __init__(self, port):
        self.s = socket.create_connection(("127.0.0.1", port))
        self.f = self.s.makefile("rb")

    def call(self, *args):
        out = b"*%d\r\n" % len(args)
        for a in args:
            a = a.encode()
            out += b"$%d\r\n%s\r\n" % (len(a), a)
        self.s.sendall(out)
        return self.read()

    def read(self):
        line = self.f.readline()[:-2]
        t, rest = line[:1], line[1:]
        if t == b"+":
            return rest.decode()
        if t == b"-":
            raise RuntimeError(rest.decode())
        if t == b":":
            return int(rest)
        if t == b"$":
            n = int(rest)
            if n < 0:
                return None
            data = self.f.read(n + 2)[:-2]
            return data.decode()
        if t == b"*":
            n = int(rest)
            return None if n < 0 else [self.read() for _ in range(n)]
        raise RuntimeError(f"unexpected reply {line!r}")


def names():
    table = (SRC / "table.rs").read_text()
    return re.findall(r'^\s+\("([A-Z_\-]+)", \d+, (?:\d+|ANY)\),', table, re.M)


def strs(items):
    return "&[" + ", ".join('"%s"' % i for i in items) + "]"


def access(info):
    """What the command does with its keys, per key spec: 1 reads the
    value, 2 changes it, 3 both, 0 neither (EXISTS, TYPE)."""
    out = []
    for spec in info[8]:
        flags = spec[spec.index("flags") + 1]
        reads = "access" in flags
        writes = any(f in flags for f in ("insert", "update", "delete"))
        out.append(str(reads + 2 * writes))
    return "&[" + ", ".join(out) + "]"


def meta(info, docs, subs, indent):
    name, arity, flags, first, last, step, acl, tips = info[:8]
    group = docs.get("group", "")
    pad = " " * indent
    out = [f"{pad}Meta {{"]
    out.append(f'{pad}    name: "{name}",')
    out.append(f"{pad}    arity: {arity},")
    out.append(f"{pad}    flags: {strs(flags)},")
    out.append(f"{pad}    keys: ({first}, {last}, {step}),")
    out.append(f"{pad}    access: {access(info)},")
    out.append(f"{pad}    acl: {strs(acl)},")
    out.append(f"{pad}    tips: {strs(tips)},")
    out.append(f'{pad}    group: "{group}",')
    if subs:
        out.append(f"{pad}    subs: &[")
        out.extend(subs)
        out.append(f"{pad}    ],")
    else:
        out.append(f"{pad}    subs: &[],")
    out.append(f"{pad}}},")
    return out


def docs_map(reply):
    out = {}
    for i in range(0, len(reply), 2):
        fields = reply[i + 1]
        out[reply[i]] = {fields[j]: fields[j + 1] for j in range(0, len(fields), 2)}
    return out


def main():
    c = Conn(int(sys.argv[1]))
    lines = []
    have = set()
    for name in sorted(names(), key=str.lower):
        (info,) = c.call("COMMAND", "INFO", name)
        if info is None:
            sys.exit(f"reference server doesn't know {name}")
        docs = docs_map(c.call("COMMAND", "DOCS", name)).get(name.lower(), {})
        subs = []
        for sub in SUBCOMMANDS.get(name, []):
            full = f"{name.lower()}|{sub.lower()}"
            (si,) = c.call("COMMAND", "INFO", full)
            if si is None:
                sys.exit(f"reference server doesn't know {full}")
            sd = docs.get("subcommands")
            sdocs = docs_map(sd).get(full, {}) if sd else {}
            subs += meta(si, sdocs, [], 12)
        lines += meta(info, docs, subs, 4)
        have.add(name.lower())
        have.update(f"{name.lower()}|{sub.lower()}" for sub in SUBCOMMANDS.get(name, []))
    # Modules' commands (json.get, vadd, ...) aren't part of the server.
    absent = sorted(
        n.lower() for n in c.call("COMMAND", "LIST") if n not in have and "." not in n
    )
    body = "\n".join(lines)
    (SRC / "meta.rs").write_text(
        "//! Command metadata for `COMMAND`: arity, flags, key positions, ACL\n"
        "//! categories. Generated by `scripts/gen_command_meta.py` from the\n"
        "//! reference server's `COMMAND INFO`; regenerate rather than edit.\n\n"
        "pub struct Meta {\n"
        "    /// Lowercase, `container|sub` for subcommands.\n"
        "    pub name: &'static str,\n"
        "    /// Argument count including the name; negative means at least.\n"
        "    pub arity: i64,\n"
        "    pub flags: &'static [&'static str],\n"
        "    /// First key, last key (negative counts from the end), step.\n"
        "    pub keys: (i64, i64, i64),\n"
        "    /// Per key spec: reads the key's value (1), changes it (2), both (3)\n"
        "    /// or neither (0). The first key uses the first, later ones the last.\n"
        "    pub access: &'static [u8],\n"
        "    pub acl: &'static [&'static str],\n"
        "    pub tips: &'static [&'static str],\n"
        "    pub group: &'static str,\n"
        "    pub subs: &'static [Meta],\n"
        "}\n\n"
        "#[rustfmt::skip]\n"
        "pub const META: &[Meta] = &[\n" + body + "\n];\n\n"
        "/// Commands and subcommands of the reference server NameoKV doesn't have.\n"
        "#[rustfmt::skip]\n"
        "pub const ABSENT: &[&str] = &[\n"
        + "".join(f'    "{n}",\n' for n in absent) + "];\n"
    )


main()
