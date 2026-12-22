"""Business logic (stateless) + định tuyến tin nhắn giữa các gateway.

Gateway giữ kết nối (stateful). Service này KHÔNG giữ state gì trong RAM:
mọi state nằm ở Redis (routing, counter, dedup) và DB (message, receipt).
=> có thể chạy bao nhiêu instance tuỳ ý, scale ngang thoải mái.
"""
from __future__ import annotations

import json
import logging
import time
import uuid
from collections import defaultdict

from .storage import MessageStore, SeqConflict

log = logging.getLogger("chat.service")

PRESENCE_TTL = 30          # giây; gateway refresh mỗi 10s
DEDUP_TTL = 24 * 3600      # cửa sổ chống trùng ở tầng cache
MAX_BODY = 4096
SYNC_PAGE = 200


class ChatError(Exception):
    pass


def dm_id(a: str, b: str) -> str:
    """ID cuộc chat 1-1 tất định: alice+bob và bob+alice ra cùng 1 conv."""
    x, y = sorted((a, b))
    return f"dm:{x}:{y}"


class Router:
    """Connection registry + Pub/Sub.

    Redis:
        conns:{user}  HASH  conn_id -> gateway_id   (TTL, hỗ trợ nhiều thiết bị)
        gw:{gateway}  CHANNEL mà mỗi gateway subscribe

    Vì sao publish theo kênh của GATEWAY chứ không phải kênh của USER?
    -> Với 10M user online, mỗi gateway phải SUBSCRIBE ~50K kênh; còn theo
       gateway thì chỉ 1 kênh/gateway, và tin cho nhiều user cùng gateway
       được gộp thành 1 lần publish.
    """

    def __init__(self, redis):
        self.r = redis

    async def register(self, user: str, conn_id: str, gw_id: str):
        async with self.r.pipeline(transaction=False) as p:
            p.hset(f"conns:{user}", conn_id, gw_id)
            p.expire(f"conns:{user}", PRESENCE_TTL)
            await p.execute()

    async def unregister(self, user: str, conn_id: str):
        await self.r.hdel(f"conns:{user}", conn_id)

    async def refresh(self, entries: list[tuple[str, str, str]]):
        """Heartbeat phía server: gom cả nghìn user vào 1 round-trip (pipeline)."""
        if not entries:
            return
        async with self.r.pipeline(transaction=False) as p:
            for user, conn_id, gw_id in entries:
                p.hset(f"conns:{user}", conn_id, gw_id)
                p.expire(f"conns:{user}", PRESENCE_TTL)
            await p.execute()

    async def deliver(self, users: list[str], event: dict, exclude_conn: str | None = None):
        """Đẩy event tới các user đang online. Trả về danh sách user offline.

        Redis Pub/Sub là AT-MOST-ONCE: gateway chết / mạng chập chờn -> tin mất.
        Điều đó chấp nhận được vì tin đã nằm trong DB, client sẽ sync lại.
        """
        async with self.r.pipeline(transaction=False) as p:
            for u in users:
                p.hgetall(f"conns:{u}")
            results = await p.execute()

        by_gw: dict[str, set[str]] = defaultdict(set)
        offline = []
        for u, conns in zip(users, results):
            if not conns:
                offline.append(u)
            for gw in conns.values():
                by_gw[gw].add(u)

        for gw, us in by_gw.items():
            await self.r.publish(
                f"gw:{gw}",
                json.dumps({"users": sorted(us), "event": event, "exclude_conn": exclude_conn}),
            )
        return offline


class ChatService:
    def __init__(self, redis, store: MessageStore, router: Router, push=None):
        self.r = redis
        self.store = store
        self.router = router
        self.push = push or (lambda user, msg: log.info("PUSH -> %s: %s", user, msg["body"]))

    # ------------------------------------------------------------------ groups
    async def create_group(self, creator: str, conv_id: str, members: list[str]):
        if not conv_id.startswith("group:"):
            raise ChatError("group conv_id must start with 'group:'")
        await self.store.ensure_conversation(conv_id, "group", sorted({creator, *members}))
        return {"type": "group_created", "conv_id": conv_id}

    # -------------------------------------------------------------------- send
    async def send(self, sender: str, p: dict) -> tuple[dict, dict | None, list[str]]:
        """Write path. Trả về (ack, message_to_fanout | None, members).

        1. Validate + idempotency check (Redis, nhanh)
        2. Cấp seq theo conversation (Redis INCR, atomic)  -> THỨ TỰ
        3. Ghi DB (UNIQUE(sender, client_msg_id) chặn trùng lần 2) -> BỀN VỮNG
        4. Ack cho sender  (chỉ sau khi đã ghi DB!)
        5. Fan-out qua Pub/Sub (gateway gọi sau khi gửi ack)
        """
        body = p.get("text", "")
        cmid = p.get("client_msg_id")
        if not cmid or not isinstance(body, str) or not body or len(body) > MAX_BODY:
            raise ChatError("invalid message")

        conv_id = dm_id(sender, p["to"]) if p.get("to") else (p.get("conv_id") or "")
        members = await self.store.members(conv_id)
        if not members and p.get("to"):  # DM đầu tiên: tạo conv (chỉ 1 lần, không phải mỗi tin)
            await self.store.ensure_conversation(conv_id, "dm", [sender, p["to"]])
            members = await self.store.members(conv_id)
        if sender not in members:
            raise ChatError(f"not a member of {conv_id!r}")

        dedup_key = f"dedup:{sender}:{cmid}"
        cached = await self.r.get(dedup_key)
        if cached:  # client retry vì mất ack -> trả lại đúng ack cũ, không tạo tin mới
            return {"type": "ack", "duplicate": True, **json.loads(cached)}, None, members

        msg = {
            "conv_id": conv_id,
            "msg_id": uuid.uuid4().hex,
            "sender": sender,
            "client_msg_id": cmid,
            "body": body,
            "created_at": time.time(),  # chỉ để hiển thị; thứ tự dựa vào seq
        }
        for _ in range(3):
            msg["seq"] = await self.r.incr(f"seq:{conv_id}")
            try:
                saved, dup = await self.store.insert_message(msg)
                break
            except SeqConflict:
                # Redis mất counter (restart không bật AOF...) -> đẩy counter vượt DB.
                top = await self.store.max_seq(conv_id)
                await self.r.incrby(f"seq:{conv_id}", top)
                log.warning("seq conflict on %s, reseeded counter above %d", conv_id, top)
        else:
            raise ChatError("could not allocate seq")

        ack_info = {k: saved[k] for k in ("client_msg_id", "conv_id", "seq", "msg_id", "created_at")}
        await self.r.set(dedup_key, json.dumps(ack_info), ex=DEDUP_TTL)
        ack = {"type": "ack", "duplicate": dup, **ack_info}
        return ack, (None if dup else saved), members

    async def fanout(self, msg: dict, members: list[str], exclude_conn: str | None):
        # Gửi cả cho chính sender (các thiết bị khác của họ), trừ connection gốc.
        offline = await self.router.deliver(members, {"type": "message", **msg}, exclude_conn)
        for u in offline:
            if u != msg["sender"]:
                self.push(u, msg)  # APNs/FCM ở production; tin vẫn chờ trong DB

    # ---------------------------------------------------------------- receipts
    async def mark(self, user: str, conv_id: str, seq: int, kind: str):
        """Delivered/Read là watermark luỹ tiến: 'tôi đã nhận/đọc mọi tin <= seq'."""
        if kind not in ("delivered", "read"):
            raise ChatError("bad receipt kind")
        res = await self.store.advance_receipt(conv_id, user, kind, int(seq))
        if res is None:
            raise ChatError("not a member")
        delivered, read, changed = res
        if not changed:
            return  # ack trùng/cũ -> không làm ồn hệ thống
        others = [m for m in await self.store.members(conv_id) if m != user]
        await self.router.deliver(others, {
            "type": "receipt", "conv_id": conv_id, "user": user,
            "delivered": delivered, "read": read,
        })

    # -------------------------------------------------------------------- sync
    async def sync_conv(self, user: str, conv_id: str, after: int) -> dict:
        if user not in await self.store.members(conv_id):
            raise ChatError("not a member")
        msgs = await self.store.messages_after(conv_id, int(after), SYNC_PAGE + 1)
        return {
            "type": "sync", "conv_id": conv_id,
            "messages": msgs[:SYNC_PAGE], "has_more": len(msgs) > SYNC_PAGE,
            "receipts": await self.store.receipts(conv_id),
        }

    async def initial_sync(self, user: str, cursors: dict[str, int]) -> list[dict]:
        """Khi (re)connect: trả mọi tin user chưa có -> đây là cách tin 'offline' tới tay.

        Cursor ưu tiên lấy từ client (client biết chính xác nó có gì, hỗ trợ đa thiết bị);
        nếu không có thì dùng delivered watermark trên server.
        """
        events = []
        for c in await self.store.conversations_of(user):
            after = cursors.get(c["conv_id"], c["delivered_seq"])
            ev = await self.sync_conv(user, c["conv_id"], after)
            if ev["messages"] or ev["receipts"]:
                events.append(ev)
        return events
