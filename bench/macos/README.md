# Quick comparison on a Mac (not for publishing)

`run.sh` runs Redis, Valkey, KeyDB, Garnet, Kvrocks, PikiwiDB, SableDB and
NameoKV one after another on a Mac with memtier_benchmark (no CPU pinning).

**First run, 2026-12-20 (M3 Max, `results/2026-12-20/`): the numbers don't
compare the servers.** Every server that answers in under ~2 ms reaches the
same ~90-105k requests/s unpipelined (~1.5M with 16 pipelined): the median
latency stays at ~2 ms with 10, 50 or 200 connections, with memtier or
valkey-benchmark, with 4, 8 or 10 client threads. The cap is in the
machine's loopback path; that laptop runs the Little Snitch network
extension, which sees every TCP connection, including those to 127.0.0.1.
Only the servers below the cap show up as slower (Kvrocks ~60k / 260k,
PikiwiDB ~90k / 200k).

Use `bench/compare/` on hizir (Linux, pinned cores) for real numbers.
