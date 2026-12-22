"""Client SDK: half of the delivery guarantee lives here.

  * Outbox: unacked messages are kept and resent on reconnect (same client_msg_id)
  * Reconnect: exponential backoff + jitter (avoids a "thundering herd" when a gateway dies)
  * Ordering: store messages by seq, display sorted by seq, dedupe by (conv, seq)
  * Gap detection: got seq=7 but only have up to 5 -> proactively sync(after=5)
  * Receipts: cumulative Delivered acks, batched (debounced) -> 1 frame instead of N
"""
from __future__ import annotations

import asyncio
import itertools
import json
import random
import uuid
from collections import defaultdict

from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed

ACK_DEBOUNCE = 0.05


class ChatClient:
    def __init__(self, user_id: str, urls: list[str], on_event=None, auto_read: bool = False):
        self.user = user_id
        self._urls = itertools.cycle(urls)  # simulates a load balancer
        self.on_event = on_event or (lambda c, ev: None)
        self.auto_read = auto_read          # True = the chat screen is open

        self.messages: dict[str, dict[int, dict]] = defaultdict(dict)  # conv -> seq -> msg
        self.cursor: dict[str, int] = {}                                # conv -> highest seq we have
        self.receipts: dict[str, dict[str, dict]] = defaultdict(dict)   # conv -> user -> {delivered, read}
        self.outbox: dict[str, dict] = {}                               # client_msg_id -> frame

        self.ws = None
        self.gateway = None
        self.connected = asyncio.Event()
        self._dirty_acks: set[str] = set()
        self._ack_task = None
        self._stop = False
        self._task = None

    # ---------------------------------------------------------------- lifecycle
    def start(self):
        self._task = asyncio.create_task(self._run())
        return self

    async def close(self):
        self._stop = True
        if self.ws:
            await self.ws.close()
        if self._task:
            await asyncio.gather(self._task, return_exceptions=True)

    async def _run(self):
        attempt = 0
        while not self._stop:
            url = next(self._urls)
            try:
                async with connect(url, ping_interval=20, ping_timeout=20, open_timeout=3) as ws:
                    self.ws, attempt = ws, 0
                    await ws.send(json.dumps({
                        "type": "hello", "user_id": self.user, "cursors": self.cursor,
                    }))
                    for frame in list(self.outbox.values()):  # resend unacked messages
                        await ws.send(json.dumps(frame))
                    async for raw in ws:
                        await self._handle(json.loads(raw))
            except (OSError, ConnectionClosed, asyncio.TimeoutError):
                pass
            finally:
                self.ws = None
                self.connected.clear()
            if self._stop:
                break
            delay = min(10.0, 0.2 * 2 ** attempt) * random.uniform(0.5, 1.0)  # backoff + jitter
            attempt += 1
            await asyncio.sleep(delay)

    # ------------------------------------------------------------------ actions
    async def send(self, text: str, to: str | None = None, conv_id: str | None = None) -> str:
        cmid = uuid.uuid4().hex
        frame = {"type": "send", "client_msg_id": cmid, "text": text}
        frame.update({"to": to} if to else {"conv_id": conv_id})
        self.outbox[cmid] = frame  # put it in the outbox BEFORE sending
        await self._raw(frame)     # if offline, fine: it is resent on reconnect
        return cmid

    async def mark_read(self, conv_id: str):
        if conv_id in self.cursor:
            await self._raw({"type": "read", "conv_id": conv_id, "seq": self.cursor[conv_id]})

    async def create_group(self, conv_id: str, members: list[str]):
        await self._raw({"type": "create_group", "conv_id": conv_id, "members": members})

    async def _raw(self, frame: dict):
        ws = self.ws
        if ws is not None:
            try:
                await ws.send(json.dumps(frame))
            except ConnectionClosed:
                pass

    # ------------------------------------------------------------------ inbound
    def _store(self, m: dict) -> bool:
        conv, seq = m["conv_id"], m["seq"]
        if seq in self.messages[conv]:
            return False  # duplicate (at-least-once) -> ignore
        self.messages[conv][seq] = m
        return True

    async def _handle(self, ev: dict):
        t = ev["type"]
        conv = ev.get("conv_id")
        if t in ("ack", "message", "group_created") and conv not in self.receipts:
            # First time we see this conv: sync to learn all members and their receipts
            self.receipts[conv] = {}
            await self._raw({"type": "sync", "conv_id": conv, "after": self.cursor.get(conv, 0)})
        if t == "welcome":
            self.gateway = ev["gateway"]
            self.connected.set()
        elif t == "ack":
            frame = self.outbox.pop(ev["client_msg_id"], None) or {}
            self._store({**ev, "sender": self.user, "body": frame.get("text", "")})
            self._advance(ev["conv_id"], ev["seq"])
        elif t == "message":
            conv, seq = ev["conv_id"], ev["seq"]
            last = self.cursor.get(conv, 0)
            if self._store(ev):
                if seq > last + 1:  # something is missing in between -> fill the gap
                    await self._raw({"type": "sync", "conv_id": conv, "after": last})
                self._advance(conv, seq)
                if ev["sender"] != self.user:
                    self._schedule_ack(conv)
        elif t == "sync":
            conv = ev["conv_id"]
            self.receipts[conv].update(ev.get("receipts", {}))
            new = [m for m in ev["messages"] if self._store(m)]
            for m in ev["messages"]:
                self._advance(conv, m["seq"])
            if ev["has_more"]:
                await self._raw({"type": "sync", "conv_id": conv, "after": self.cursor[conv]})
            if any(m["sender"] != self.user for m in new):
                self._schedule_ack(conv)
        elif t == "receipt":
            self.receipts[ev["conv_id"]][ev["user"]] = {
                "delivered": ev["delivered"], "read": ev["read"],
            }
        self.on_event(self, ev)

    def _advance(self, conv: str, seq: int):
        self.cursor[conv] = max(self.cursor.get(conv, 0), seq)

    def _schedule_ack(self, conv: str):
        """Batch acks: 100 messages arriving within 50ms -> 1 frame 'delivered seq=max'."""
        self._dirty_acks.add(conv)
        if self._ack_task is None or self._ack_task.done():
            self._ack_task = asyncio.create_task(self._flush_acks())

    async def _flush_acks(self):
        await asyncio.sleep(ACK_DEBOUNCE)
        convs, self._dirty_acks = self._dirty_acks, set()
        for conv in convs:
            kind = "read" if self.auto_read else "delivered"
            await self._raw({"type": kind, "conv_id": conv, "seq": self.cursor[conv]})

    # ------------------------------------------------------------------ helpers
    def timeline(self, conv: str) -> list[dict]:
        return [self.messages[conv][s] for s in sorted(self.messages[conv])]

    def status(self, conv: str, seq: int) -> str:
        """Status of MY message: sent ✓ / delivered ✓✓ / read (blue).
        Group: 'delivered' only once ALL other members have received it (min watermark)."""
        others = [r for u, r in self.receipts.get(conv, {}).items() if u != self.user]
        if others and min(r["read"] for r in others) >= seq:
            return "read"
        if others and min(r["delivered"] for r in others) >= seq:
            return "delivered"
        return "sent"
