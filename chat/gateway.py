"""WebSocket Gateway: the only STATEFUL layer in the system.

Job: hold long-lived connections to clients, receive/send frames, and do NOTHING heavy.
Each gateway:
  * subscribes to exactly 1 Redis channel  gw:{gateway_id}
  * records in Redis "user X is on this gateway" (conns:{user}) and refreshes it periodically
  * processes each connection's frames SEQUENTIALLY -> preserves one client's send order
"""
from __future__ import annotations

import asyncio
import json
import logging
import uuid
from collections import defaultdict

from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed

from .service import ChatError, ChatService, Router
from .storage import MessageStore

log = logging.getLogger("chat.gateway")

SEND_TIMEOUT = 5.0         # client too slow -> disconnect (backpressure, protects gateway RAM)
PRESENCE_REFRESH = 10.0


class Gateway:
    def __init__(self, gw_id: str, host: str, port: int, redis, store: MessageStore, push=None):
        self.gw_id, self.host, self.port = gw_id, host, port
        self.redis = redis
        self.router = Router(redis)
        self.service = ChatService(redis, store, self.router, push)
        self.local: dict[str, dict[str, object]] = defaultdict(dict)  # user -> conn_id -> ws
        self._tasks: list[asyncio.Task] = []
        self._server = None
        self._crashed = False

    # ---------------------------------------------------------------- lifecycle
    async def start(self):
        self._pubsub = self.redis.pubsub()
        await self._pubsub.subscribe(f"gw:{self.gw_id}")
        self._tasks = [
            asyncio.create_task(self._pubsub_loop()),
            asyncio.create_task(self._presence_loop()),
        ]
        self._server = await serve(
            self._handler, self.host, self.port,
            ping_interval=20, ping_timeout=20,   # heartbeat: detect dead connections
            max_size=64 * 1024,                  # reject oversized frames
            max_queue=32,                        # backpressure on reads
        )
        log.info("[%s] listening on ws://%s:%d", self.gw_id, self.host, self.port)

    async def stop(self, crash: bool = False):
        """crash=True simulates a sudden gateway death: the Redis registry is not cleaned up."""
        self._crashed = crash
        for t in self._tasks:
            t.cancel()
        self._server.close()
        await self._server.wait_closed()
        if not crash:
            for user, conns in list(self.local.items()):
                for cid in list(conns):
                    await self.router.unregister(user, cid)
        await self._pubsub.aclose()
        log.info("[%s] stopped%s", self.gw_id, " (CRASH)" if crash else "")

    # --------------------------------------------------------------- inbound
    async def _handler(self, ws):
        try:
            hello = json.loads(await asyncio.wait_for(ws.recv(), 10))
            user = hello["user_id"]  # production: verify a JWT/session token here
            assert hello.get("type") == "hello" and isinstance(user, str) and user
        except Exception:
            await ws.close(1008, "hello required")
            return

        conn_id = uuid.uuid4().hex[:12]
        # Register FIRST, then sync: a message arriving during sync may be received twice
        # (the client dedupes by seq) but is NEVER missed -> at-least-once.
        self.local[user][conn_id] = ws
        await self.router.register(user, conn_id, self.gw_id)
        log.info("[%s] %s connected (%s)", self.gw_id, user, conn_id)
        try:
            await self._send(ws, {"type": "welcome", "conn_id": conn_id, "gateway": self.gw_id})
            for ev in await self.service.initial_sync(user, hello.get("cursors") or {}):
                await self._send(ws, ev)
            async for raw in ws:
                try:
                    await self._dispatch(user, conn_id, ws, json.loads(raw))
                except (ChatError, ValueError, KeyError, TypeError) as e:
                    await self._send(ws, {"type": "error", "error": str(e)})
        except ConnectionClosed:
            pass
        finally:
            self.local[user].pop(conn_id, None)
            if not self.local[user]:
                del self.local[user]
            if not self._crashed:  # a process that really died wouldn't get to run this
                try:
                    await self.router.unregister(user, conn_id)
                except Exception:
                    pass  # Redis error: the TTL will clean it up
            log.info("[%s] %s disconnected (%s)", self.gw_id, user, conn_id)

    async def _dispatch(self, user: str, conn_id: str, ws, m: dict):
        t = m.get("type")
        if t == "send":
            ack, msg, members = await self.service.send(user, m)
            await self._send(ws, ack)  # the sender sees "✓ sent" as soon as it's in the DB
            if msg:
                await self.service.fanout(msg, members, exclude_conn=conn_id)
        elif t in ("delivered", "read"):
            await self.service.mark(user, m["conv_id"], m["seq"], t)
        elif t == "sync":
            await self._send(ws, await self.service.sync_conv(user, m["conv_id"], m.get("after", 0)))
        elif t == "create_group":
            await self._send(ws, await self.service.create_group(user, m["conv_id"], m["members"]))
        else:
            raise ChatError(f"unknown type {t!r}")

    # -------------------------------------------------------------- outbound
    async def _send(self, ws, event: dict):
        try:
            await asyncio.wait_for(ws.send(json.dumps(event)), SEND_TIMEOUT)
        except asyncio.TimeoutError:
            log.warning("[%s] slow consumer, closing", self.gw_id)
            await ws.close(1013, "slow consumer")

    async def _pubsub_loop(self):
        while True:
            try:
                m = await self._pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
                if not m:
                    continue
                data = json.loads(m["data"])
                targets = [
                    ws
                    for u in data["users"]
                    for cid, ws in list(self.local.get(u, {}).items())
                    if cid != data.get("exclude_conn")
                ]
                # No matching ws means a stale registry entry (the user moved gateways) -> skip;
                # the client will notice the seq gap and sync on its own.
                await asyncio.gather(
                    *(self._send(ws, data["event"]) for ws in targets),
                    return_exceptions=True,
                )
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("[%s] pubsub loop error", self.gw_id)
                await asyncio.sleep(0.5)

    async def _presence_loop(self):
        while True:
            await asyncio.sleep(PRESENCE_REFRESH)
            entries = [(u, cid, self.gw_id) for u, cs in self.local.items() for cid in cs]
            try:
                await self.router.refresh(entries)
            except Exception:
                log.exception("[%s] presence refresh failed", self.gw_id)
