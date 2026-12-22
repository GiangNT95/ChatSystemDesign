"""Message Persistence — nguồn sự thật (source of truth) của hệ thống.

Demo dùng SQLite cho dễ chạy. Production thường dùng Cassandra/ScyllaDB:
    PRIMARY KEY ((conv_id), seq)   -> partition theo cuộc hội thoại, sort theo seq
Truy vấn chính của chat app là "lấy tin của conv X có seq > N" -> range scan
trên 1 partition, cực nhanh và scale ngang được.

Quy tắc vàng: tin nhắn PHẢI được ghi xuống đây TRƯỚC khi ack cho người gửi.
Mọi thứ khác (Pub/Sub, push notification) chỉ là "đường tắt" để giao nhanh;
nếu đường tắt mất tin thì client vẫn lấy lại được từ đây qua sync.
"""
from __future__ import annotations

import asyncio
import sqlite3
import threading
import time

SCHEMA = """
CREATE TABLE IF NOT EXISTS conversations (
    conv_id    TEXT PRIMARY KEY,
    kind       TEXT NOT NULL,            -- 'dm' | 'group'
    created_at REAL NOT NULL
);

-- Trạng thái Delivered/Read lưu dạng WATERMARK theo (conv, user),
-- không lưu theo từng tin: 1 row thay cho N row, 1 ack phủ N tin.
CREATE TABLE IF NOT EXISTS members (
    conv_id       TEXT NOT NULL,
    user_id       TEXT NOT NULL,
    delivered_seq INTEGER NOT NULL DEFAULT 0,
    read_seq      INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (conv_id, user_id)
);
CREATE INDEX IF NOT EXISTS idx_members_user ON members(user_id);

CREATE TABLE IF NOT EXISTS messages (
    conv_id       TEXT NOT NULL,
    seq           INTEGER NOT NULL,      -- thứ tự trong conversation
    msg_id        TEXT NOT NULL,
    sender        TEXT NOT NULL,
    client_msg_id TEXT NOT NULL,         -- idempotency key do client sinh
    body          TEXT NOT NULL,
    created_at    REAL NOT NULL,
    PRIMARY KEY (conv_id, seq),
    UNIQUE (sender, client_msg_id)       -- chặn trùng khi client retry
);
"""


class SeqConflict(Exception):
    """seq đã bị dùng (vd Redis mất counter sau khi restart)."""


class MessageStore:
    def __init__(self, path: str):
        self._db = sqlite3.connect(path, check_same_thread=False)
        self._db.row_factory = sqlite3.Row
        self._lock = threading.Lock()
        with self._lock:
            self._db.execute("PRAGMA journal_mode=WAL")
            self._db.execute("PRAGMA synchronous=NORMAL")
            self._db.executescript(SCHEMA)

    async def _run(self, fn, *args):
        # sqlite3 là blocking I/O -> đẩy ra thread để KHÔNG chặn event loop.
        # (Chặn event loop = mọi kết nối WebSocket trên gateway đều bị đứng.)
        def locked():
            with self._lock:
                return fn(*args)

        return await asyncio.to_thread(locked)

    def close(self):
        with self._lock:
            self._db.close()

    # ------------------------------------------------------------ conversations
    async def ensure_conversation(self, conv_id: str, kind: str, members: list[str]):
        def fn():
            with self._db:
                self._db.execute(
                    "INSERT OR IGNORE INTO conversations VALUES (?,?,?)",
                    (conv_id, kind, time.time()),
                )
                self._db.executemany(
                    "INSERT OR IGNORE INTO members(conv_id, user_id) VALUES (?,?)",
                    [(conv_id, u) for u in members],
                )

        await self._run(fn)

    async def members(self, conv_id: str) -> list[str]:
        def fn():
            rows = self._db.execute(
                "SELECT user_id FROM members WHERE conv_id=?", (conv_id,)
            ).fetchall()
            return [r["user_id"] for r in rows]

        return await self._run(fn)

    async def conversations_of(self, user_id: str) -> list[dict]:
        def fn():
            rows = self._db.execute(
                "SELECT conv_id, delivered_seq, read_seq FROM members WHERE user_id=?",
                (user_id,),
            ).fetchall()
            return [dict(r) for r in rows]

        return await self._run(fn)

    async def receipts(self, conv_id: str) -> dict[str, dict]:
        def fn():
            rows = self._db.execute(
                "SELECT user_id, delivered_seq, read_seq FROM members WHERE conv_id=?",
                (conv_id,),
            ).fetchall()
            return {
                r["user_id"]: {"delivered": r["delivered_seq"], "read": r["read_seq"]}
                for r in rows
            }

        return await self._run(fn)

    # ----------------------------------------------------------------- messages
    async def insert_message(self, msg: dict) -> tuple[dict, bool]:
        """Trả về (message, is_duplicate). Ném SeqConflict nếu seq đã tồn tại."""

        def fn():
            existing = self._db.execute(
                "SELECT * FROM messages WHERE sender=? AND client_msg_id=?",
                (msg["sender"], msg["client_msg_id"]),
            ).fetchone()
            if existing:
                return dict(existing), True
            try:
                with self._db:
                    self._db.execute(
                        "INSERT INTO messages VALUES (?,?,?,?,?,?,?)",
                        (msg["conv_id"], msg["seq"], msg["msg_id"], msg["sender"],
                         msg["client_msg_id"], msg["body"], msg["created_at"]),
                    )
            except sqlite3.IntegrityError as e:
                if "client_msg_id" in str(e):  # race giữa 2 lần retry đồng thời
                    row = self._db.execute(
                        "SELECT * FROM messages WHERE sender=? AND client_msg_id=?",
                        (msg["sender"], msg["client_msg_id"]),
                    ).fetchone()
                    return dict(row), True
                raise SeqConflict(str(e)) from e
            return msg, False

        return await self._run(fn)

    async def messages_after(self, conv_id: str, after_seq: int, limit: int) -> list[dict]:
        def fn():
            rows = self._db.execute(
                "SELECT * FROM messages WHERE conv_id=? AND seq>? ORDER BY seq LIMIT ?",
                (conv_id, after_seq, limit),
            ).fetchall()
            return [dict(r) for r in rows]

        return await self._run(fn)

    async def max_seq(self, conv_id: str) -> int:
        def fn():
            row = self._db.execute(
                "SELECT COALESCE(MAX(seq), 0) AS m FROM messages WHERE conv_id=?",
                (conv_id,),
            ).fetchone()
            return row["m"]

        return await self._run(fn)

    # ----------------------------------------------------------------- receipts
    async def advance_receipt(self, conv_id: str, user_id: str, kind: str, seq: int):
        """Chỉ cho watermark đi LÊN (monotonic). Ack đến trễ/trùng sẽ vô hại.

        Trả về (delivered_seq, read_seq, changed) hoặc None nếu user không thuộc conv.
        """

        def fn():
            row = self._db.execute(
                "SELECT delivered_seq, read_seq FROM members WHERE conv_id=? AND user_id=?",
                (conv_id, user_id),
            ).fetchone()
            if row is None:
                return None
            top = self._db.execute(
                "SELECT COALESCE(MAX(seq), 0) FROM messages WHERE conv_id=?", (conv_id,)
            ).fetchone()[0]
            s = min(seq, top)  # không cho ack vượt quá tin đã tồn tại
            d, r = row["delivered_seq"], row["read_seq"]
            nd, nr = max(d, s), r
            if kind == "read":
                nr = max(r, s)
                nd = max(nd, nr)  # đã đọc thì chắc chắn đã nhận
            changed = (nd, nr) != (d, r)
            if changed:
                with self._db:
                    self._db.execute(
                        "UPDATE members SET delivered_seq=?, read_seq=? "
                        "WHERE conv_id=? AND user_id=?",
                        (nd, nr, conv_id, user_id),
                    )
            return nd, nr, changed

        return await self._run(fn)
