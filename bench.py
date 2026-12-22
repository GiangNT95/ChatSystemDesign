"""Load test: N kết nối đồng thời chia đều 2 gateway, bắn tin với TỐC ĐỘ CỐ ĐỊNH.

    python bench.py --users 1000 --rate 100,200,400,800 --seconds 5

Open-loop: tin được gửi theo lịch cố định, KHÔNG chờ hệ thống trả lời
(giống user thật: họ không đợi server rảnh mới bấm gửi). Khi rate vượt
capacity, hàng đợi phình ra và latency tăng vọt -> đó là "điểm gãy".

Mỗi user i nhắn cho user i^1 (cặp 0-1, 2-3, ...), gateway gán theo i%2
-> mọi tin đều đi chéo gateway qua Pub/Sub.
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
        # Token bucket: timer Windows ~15ms nên mỗi tick gửi bù đủ số tin đến hạn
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
        await asyncio.sleep(1)  # cho hàng đợi xả hết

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
