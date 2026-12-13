"""Times every request of one client that SETs new random keys, so the
keyspace grows under it, and lists each request over a threshold with
when it happened. redis-benchmark (grow.sh) only reports the single
slowest request, which also catches the client's own stalls; this counts
them instead. Plain sockets, no dependencies.

    python3 grow-probe.py <port> [requests=4000000] [threshold_ms=0.5]
"""

import random
import socket
import sys
import time

port = int(sys.argv[1])
n = int(sys.argv[2]) if len(sys.argv) > 2 else 4_000_000
thresh = float(sys.argv[3]) if len(sys.argv) > 3 else 0.5
s = socket.create_connection(("127.0.0.1", port))
s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
rnd = random.Random(1)
edges = [0.1, 0.25, 0.5, 1, 2, 5, 10]
names = ["<0.1", "<0.25", "<0.5", "<1", "<2", "<5", "<10", ">=10"]
buckets = [0] * len(names)
slow = []
t0 = time.perf_counter_ns()
for i in range(n):
    k = b"key:%012d" % rnd.randrange(10**9)
    msg = b"*3\r\n$3\r\nSET\r\n$%d\r\n%s\r\n$3\r\nxxx\r\n" % (len(k), k)
    a = time.perf_counter_ns()
    s.sendall(msg)
    r = s.recv(64)
    while not r.endswith(b"\r\n"):
        r += s.recv(64)
    d = (time.perf_counter_ns() - a) / 1e6
    b = 0
    while b < len(edges) and d >= edges[b]:
        b += 1
    buckets[b] += 1
    if d >= thresh:
        slow.append((i, (a - t0) / 1e9, d))
print("ms buckets", dict(zip(names, buckets)))
print(f"over {thresh} ms: {len(slow)}, max {max((x[2] for x in slow), default=0):.2f} ms")
for x in slow:
    print("  request %d at %.2f s: %.2f ms" % x)
