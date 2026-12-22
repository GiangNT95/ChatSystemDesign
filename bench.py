"""Load test: N concurrent connections split across 2 gateways, sending at a FIXED RATE.

    python bench.py --users 1000 --rate 100,200,400,800 --seconds 5

Open-loop: messages are sent on a fixed schedule WITHOUT waiting for the system
to respond (like real users: they don't wait for the server to be idle before
hitting send). When the rate exceeds capacity, queues grow and latency spikes:
that's the "knee".

User i messages user i^1 (pairs 0-1, 2-3, ...) and gateways are assigned by i%2
-> every message crosses gateways via Pub/Sub.
"""
import argparse
import asyncio
import logging
import os
import statistics
import tempfile
import time

from chat.client import ChatClient
from chat.gateway import Gateway
from chat.infra import make_redis
from chat.storage import MessageStore

URLS = ["ws://127.0.0.1:9765", "ws://127.0.0.1:9766"]


async def run_rate(clients, rate: int, seconds: float, latencies: list):
    latencies.clear()
    total = int(rate * seconds)
    t0 = time.perf_counter()
    sent = 0
    while sent < total:
        # Token bucket: the Windows timer is ~15ms, so each tick catches up on every message due
        due = min(total, int((time.perf_counter() - t0) * rate) + 1)
        while sent < due:
            i = sent % len(clients)
            await clients[i].send(str(time.perf_counter()), to=f"u{i ^ 1}")
            sent += 1
        await asyncio.sleep(0.005)
    deadline = time.perf_counter() + 60
    while len(latencies) < total and time.perf_counter() < deadline:
        await asyncio.sleep(0.05)
    lat = sorted(x * 1000 for x in latencies)
    q = statistics.quantiles(lat, n=100)
    print(f"rate {rate:>5}/s | delivered {len(lat)}/{total} | "
          f"p50 {q[49]:7.1f}ms  p95 {q[94]:7.1f}ms  p99 {q[98]:7.1f}ms")


async def main(n_users: int, rates: list[int], seconds: float):
    store = MessageStore(os.path.join(tempfile.mkdtemp(), "bench.db"))
    gws = [Gateway(f"gw-{i}", "127.0.0.1", 9765 + i, make_redis(), store, push=lambda u, m: None)
           for i in range(2)]
    for g in gws:
        await g.start()

    latencies: list[float] = []

    def on_event(c, ev):
        if ev["type"] == "message" and ev["sender"] != c.user:
            latencies.append(time.perf_counter() - float(ev["body"]))

    t0 = time.perf_counter()
    clients = [ChatClient(f"u{i}", [URLS[i % 2]], on_event).start() for i in range(n_users)]
    await asyncio.gather(*(c.connected.wait() for c in clients))
    print(f"{n_users} concurrent connections in {time.perf_counter() - t0:.2f}s "
          f"(per gateway: {[sum(len(v) for v in g.local.values()) for g in gws]})")

    for r in rates:
        await run_rate(clients, r, seconds, latencies)
        await asyncio.sleep(1)  # let the queues drain

    await asyncio.gather(*(c.close() for c in clients))
    for g in gws:
        await g.stop()
    store.close()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--users", type=int, default=500)
    ap.add_argument("--rate", default="100,200,400,800")
    ap.add_argument("--seconds", type=float, default=5)
    a = ap.parse_args()
    logging.basicConfig(level=logging.ERROR)
    asyncio.run(main(a.users, [int(x) for x in a.rate.split(",")], a.seconds))
