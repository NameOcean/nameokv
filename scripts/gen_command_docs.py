#!/usr/bin/env python3
"""Writes docs/commands.md: every command of the reference server, and
whether NameoKV supports it, partly supports it, or lacks it.

The command list comes from the reference server's `COMMAND DOCS`, the
supported list from NameoKV's own. "Partial" is decided by hand in PARTIAL
below (a sentence each); a container command (CLIENT, CONFIG, ...) is also
partial when some of its subcommands are missing.

Usage: gen_command_docs.py <reference port> <nameokv port>
"""
import pathlib, sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from gen_command_meta import Conn, docs_map  # noqa: E402

ROOT = pathlib.Path(__file__).resolve().parent.parent

# Commands NameoKV runs but not in every form the reference server accepts.
PARTIAL = {
    "AUTH": "Only the default user (`requirepass`); there are no ACL users.",
    "HELLO": "`AUTH` accepts only the default user (no ACL users).",
    "HSETEX": "No hash-field TTLs: `EX`/`PX`/`EXAT`/`PXAT`/`KEEPTTL` return an error; `FNX`/`FXX` work.",
    "HGETEX": "No hash-field TTLs: only `PERSIST` (a no-op) is accepted.",
    "XADD": "No `IDMP`/`IDMPAUTO` (idempotent producers, Redis 8.6) and no `KEEPREF`/`DELREF`/`ACKED` (Redis 8.2).",
    "XTRIM": "No `KEEPREF`/`DELREF`/`ACKED` (Redis 8.2).",
    "XREADGROUP": "No `CLAIM` option (Redis 8.4).",
    "XINFO STREAM": "The `idmp-*`/`iids-*`/`pids-tracked` fields always show the defaults: there are no idempotent producers.",
    "SHUTDOWN": "`NOSAVE` and `SAVE`; `NOW`, `FORCE` and `ABORT` aren't supported.",
    "WAIT": "There is no replication, so it returns 0 at once.",
    "WAITAOF": "Fsyncs the local AOF; the replica count is always 0.",
    "CONFIG SET": "Only the parameters that change at run time (see [configuration.md](configuration.md#changing-settings-at-run-time)); the others are immutable.",
    "CONFIG GET": "Only NameoKV's own parameters (see [configuration.md](configuration.md)).",
    "DUMP": "Writes RDB 11 payloads, which servers from 7.2 on load.",
    "RESTORE": "Every encoding of the supported types; stream and module values are refused.",
    "OBJECT FREQ": "Needs an LFU `maxmemory-policy`, as on the reference server.",
    "INFO": "Sections `server`, `clients`, `memory`, `persistence`, `stats`, `replication`, `cpu`, `modules`, `errorstats`, `cluster`, `keyspace`; the fields NameoKV has no equivalent for are left out.",
}

# Notes on fully supported commands.
NOTES = {}
for _c in ("EXPIRE", "PEXPIRE", "EXPIREAT", "PEXPIREAT"):
    NOTES[_c] = "`NX`, `XX`, `GT` and `LT` since the release after 0.1.0."

# Why single commands are missing (the rest are self-explanatory or listed
# per group below).
MISSING = {
    "SORT": "Not implemented yet.",
    "SORT_RO": "Not implemented yet.",
    "LCS": "Not implemented yet.",
    "MSETEX": "Not implemented yet.",
    "DELEX": "Not implemented yet.",
    "DIGEST": "Not implemented yet.",
    "PFDEBUG": "Internal debugging command.",
    "PFSELFTEST": "Internal test command.",
    "MIGRATE": "Moving keys between servers: use `DUMP`/`RESTORE`.",
    "FUNCTION": "Server-side functions aren't implemented; `EVAL`/`EVALSHA` are.",
    "FCALL": "Server-side functions aren't implemented; `EVAL`/`EVALSHA` are.",
    "FCALL_RO": "Server-side functions aren't implemented; `EVAL_RO` is.",
    "SPUBLISH": "Sharded pub/sub is for cluster mode; use `PUBLISH`.",
    "SSUBSCRIBE": "Sharded pub/sub is for cluster mode; use `SUBSCRIBE`.",
    "SUNSUBSCRIBE": "Sharded pub/sub is for cluster mode.",
    "ACL": "No ACL users: one password, `requirepass`.",
    "DEBUG": "Internal debugging command.",
    "MONITOR": "Not implemented yet.",
    "LATENCY": "Not implemented yet; `SLOWLOG` is.",
    "HOTKEYS": "Not implemented yet.",
    "LOLWUT": "Not implemented.",
    "MODULE": "Modules aren't supported.",
    "CLIENT TRACKING": "Client-side caching is on the roadmap.",
}
for _c in ("HEXPIRE", "HPEXPIRE", "HEXPIREAT", "HPEXPIREAT", "HEXPIRETIME",
           "HPEXPIRETIME", "HPERSIST", "HTTL", "HPTTL"):
    MISSING[_c] = "No hash-field TTLs yet."
for _c in ("FAILOVER", "PSYNC", "REPLCONF", "REPLICAOF", "SLAVEOF", "SYNC", "ROLE"):
    MISSING[_c] = "No replication yet (on the roadmap)."
for _c in ("XACKDEL", "XDELEX"):
    MISSING[_c] = "Not implemented yet (Redis 8.2)."
for _c in ("XCFGSET", "XIDMPRECORD"):
    MISSING[_c] = "No idempotent producers (Redis 8.6)."
for _c in ("RESTORE-ASKING", "TRIMSLOTS"):
    MISSING[_c] = "Cluster-only."
for _c in ("ECHO", "PING"):
    MISSING.pop(_c, None)

# Why whole groups or families are missing.
WHY_MISSING = {
    "geo": "Geo commands aren't implemented yet.",
    "cluster": "NameoKV has no cluster mode.",
    "module": "Vector sets (`V*` commands), a module on the reference server, aren't implemented.",
}

GROUPS = [
    ("string", "Strings"),
    ("bitmap", "Bitmaps"),
    ("hyperloglog", "HyperLogLog"),
    ("hash", "Hashes"),
    ("list", "Lists"),
    ("set", "Sets"),
    ("sorted-set", "Sorted sets"),
    ("generic", "Keys"),
    ("transactions", "Transactions"),
    ("scripting", "Scripting and functions"),
    ("pubsub", "Pub/Sub"),
    ("connection", "Connection"),
    ("server", "Server"),
    ("stream", "Streams"),
    ("geo", "Geo"),
    ("cluster", "Cluster"),
]

MARK = {"yes": "✅ supported", "partial": "🟡 partial", "no": "❌ missing"}


def docs(port):
    c = Conn(port)
    return docs_map(c.call("COMMAND", "DOCS"))


def subs_of(doc):
    s = doc.get("subcommands") or []
    return docs_map(s) if s else {}


def main():
    ref, ours = docs(int(sys.argv[1])), docs(int(sys.argv[2]))
    rows = {g: [] for g, _ in GROUPS}
    modules = {}
    counts = {"yes": 0, "partial": 0, "no": 0}

    for name in sorted(ref):
        doc = ref[name]
        group = doc.get("group", "")
        upper = name.upper()
        if group == "module":
            modules.setdefault("vector sets", []).append(upper)
            counts["no"] += 1
            continue
        mine = ours.get(name)
        ref_subs = subs_of(doc)
        if mine is None:
            status, note = "no", ""
        elif ref_subs:
            have = subs_of(mine)
            missing = sorted(s.split("|")[1].upper() for s in ref_subs if s not in have)
            notes = [f"`{upper} {s}`: {PARTIAL[f'{upper} {s}']}"
                     for s in (x.split("|")[1].upper() for x in sorted(ref_subs))
                     if f"{upper} {s}" in PARTIAL and s not in missing]
            if missing:
                notes.insert(0, "Missing subcommands: " + ", ".join(f"`{s}`" for s in missing) + ".")
            status = "partial" if notes else "yes"
            note = " ".join(notes)
        elif upper in PARTIAL:
            status, note = "partial", PARTIAL[upper]
        else:
            status, note = "yes", NOTES.get(upper, "")
        counts[status] += 1
        if group not in rows:
            group = "server"
        rows[group].append((upper, status, note))

    total = sum(counts.values())
    out = [
        "# Command compatibility",
        "",
        "Every command of the reference server (8.6), and what NameoKV does with it.",
        "Generated by `scripts/gen_command_docs.py` from both servers' `COMMAND DOCS`;",
        "regenerate rather than edit. Replies of supported commands were diffed",
        "against the reference server's, in RESP2 and RESP3.",
        "",
        f"**{counts['yes']} supported, {counts['partial']} partial, {counts['no']} missing** "
        f"(of {total}; {sum(len(v) for v in modules.values())} of the missing are vector-set commands).",
        "",
        "Behaviour shared by every command (pipelining, `WRONGTYPE`, empty",
        "collections being deleted, RESP3 reply types) is described in the",
        "[README](../README.md).",
        "",
    ]
    for group, title in GROUPS:
        items = rows[group]
        if not items:
            continue
        n = sum(1 for i in items if i[1] == "yes")
        out += [f"## {title}", "", f"{n} of {len(items)} supported."]
        if group in WHY_MISSING and n == 0:
            out += ["", WHY_MISSING[group]]
        out += ["", "| Command | Status | Notes |", "|---|---|---|"]
        for upper, status, note in items:
            text = note or (MISSING.get(upper, "") if status == "no" else "")
            out.append(f"| `{upper}` | {MARK[status]} | {text} |")
        out.append("")
    if modules:
        names = sorted(n for v in modules.values() for n in v)
        out += ["## Vector sets", "", f"0 of {len(names)} supported. " + WHY_MISSING["module"],
                "", " ".join(f"`{n}`" for n in names), ""]

    path = ROOT / "docs/commands.md"
    path.parent.mkdir(exist_ok=True)
    path.write_text("\n".join(out))
    print(f"{path}: {counts}")


if __name__ == "__main__":
    main()
