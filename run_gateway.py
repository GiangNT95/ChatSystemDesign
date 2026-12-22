"""Run a standalone gateway (several terminals = several gateways). Requires a real Redis.

    docker run -d -p 6379:6379 redis:7
    python run_gateway.py --id gw-A --port 8765 --redis redis://localhost:6379/0
    python run_gateway.py --id gw-B --port 8766 --redis redis://localhost:6379/0
"""
import argparse
import asyncio
import logging

from chat.gateway import Gateway
from chat.infra import make_redis
from chat.storage import MessageStore


async def main(a):
    gw = Gateway(a.id, a.host, a.port, make_redis(a.redis), MessageStore(a.db))
    await gw.start()
    try:
        await asyncio.Future()
    finally:
        await gw.stop()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--id", required=True)
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--redis", required=True, help="redis://host:6379/0")
    ap.add_argument("--db", default="chat.db")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    try:
        asyncio.run(main(ap.parse_args()))
    except KeyboardInterrupt:
        pass
