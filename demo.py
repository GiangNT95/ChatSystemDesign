"""End-to-end demo: 2 gateways + Redis (fakeredis) + SQLite, all in one process.

    python demo.py

Scenarios:
  1. Alice (gw-A) messages Bob (gw-B)     -> cross-gateway routing via Pub/Sub
  2. Delivered ✓✓ / Read                  -> receipt watermarks
  3. Bob offline, Alice sends 3 messages  -> stored in DB + push notification, synced when Bob returns
  4. Client retries the same client_msg_id -> idempotency, no duplicate messages
  5. Gateway B crashes while Bob is online -> Bob reconnects to gw-A, no messages lost
  6. Group chat (Carol offline)           -> group fan-out, status from the min watermark
"""
import asyncio
import json
import logging
import os
import tempfile

from chat.client import ChatClient
from chat.gateway import Gateway
from chat.infra import make_redis
from chat.service import dm_id
from chat.storage import MessageStore

A, B = "ws://127.0.0.1:8765", "ws://127.0.0.1:8766"
DM = dm_id("alice", "bob")
pushes = []


def title(s):
    print(f"\n=== {s} " + "=" * (60 - len(s)))


def show(c: ChatClient, conv: str):
    for m in c.timeline(conv):
        mark = f"  [{c.status(conv, m['seq'])}]" if m["sender"] == c.user else ""
        print(f"   {c.user:>5} sees #{m['seq']:<2} {m['sender']}: {m.get('body', '')}{mark}")


async def wait_for(cond, timeout=5.0):
    async def loop():
        while not cond():
            await asyncio.sleep(0.02)
    await asyncio.wait_for(loop(), timeout)


async def main():
    db = os.path.join(tempfile.mkdtemp(), "chat.db")
    store = MessageStore(db)
    push = lambda user, msg: pushes.append((user, msg["body"])) or print(f"   📱 PUSH -> {user}: {msg['body']}")
    gw_a = Gateway("gw-A", "127.0.0.1", 8765, make_redis(), store, push)
    gw_b = Gateway("gw-B", "127.0.0.1", 8766, make_redis(), store, push)
    await gw_a.start()
    await gw_b.start()

    alice = ChatClient("alice", [A]).start()
    bob = ChatClient("bob", [B, A]).start()  # LB: first connection goes to B, the next to A
    await alice.connected.wait()
    await bob.connected.wait()

    # ---------------------------------------------------------------- 1 + 2
    title("1. Cross-gateway delivery (alice@gw-A -> bob@gw-B)")
    await alice.send("Hi Bob!", to="bob")
    await wait_for(lambda: len(bob.messages[DM]) == 1)
    await wait_for(lambda: alice.status(DM, 1) == "delivered")
    show(bob, DM)
    show(alice, DM)

    title("2. Bob opens the chat -> Read receipt")
    await bob.mark_read(DM)
    await wait_for(lambda: alice.status(DM, 1) == "read")
    show(alice, DM)

    # ------------------------------------------------------------------- 3
    title("3. Bob goes offline, Alice sends 3 messages")
    await bob.close()
    for i in range(3):
        await alice.send(f"offline msg {i + 1}", to="bob")
    await wait_for(lambda: len(alice.messages[DM]) == 4 and not alice.outbox)
    await wait_for(lambda: len(pushes) == 3)
    show(alice, DM)
    print("   -> Bob comes back online (new client, cursor from previous session)")
    bob2 = ChatClient("bob", [A])
    bob2.cursor = dict(bob.cursor)  # a real client persists cursors in a local DB (SQLite on the device)
    bob2.messages = bob.messages
    bob2.start()
    await wait_for(lambda: len(bob2.messages[DM]) == 4)
    await wait_for(lambda: alice.status(DM, 4) == "delivered")
    show(bob2, DM)
    show(alice, DM)

    # ------------------------------------------------------------------- 4
    title("4. Idempotency: alice retries the same client_msg_id 3 times")
    acks = []
    alice.on_event = lambda c, ev: acks.append(ev) if ev["type"] == "ack" else None
    frame = {"type": "send", "client_msg_id": "retry-123", "to": "bob", "text": "pay $100"}
    for _ in range(3):
        await alice.ws.send(json.dumps(frame))
    await wait_for(lambda: len(acks) == 3)
    for a in acks:
        print(f"   ack seq={a['seq']} duplicate={a['duplicate']}")
    await wait_for(lambda: len(bob2.messages[DM]) == 5)
    await asyncio.sleep(0.2)
    print(f"   bob received 'pay $100' {sum(m['body'] == 'pay $100' for m in bob2.messages[DM].values())} time(s)")
    alice.on_event = lambda c, ev: None

    # ------------------------------------------------------------------- 5
    title("5. gw-B crashes while Bob is connected to it")
    bob3 = ChatClient("bob", [B, A])
    bob3.cursor, bob3.messages = dict(bob2.cursor), bob2.messages
    await bob2.close()
    bob3.start()
    await bob3.connected.wait()
    print(f"   bob is on {bob3.gateway}")
    await gw_b.stop(crash=True)  # the Redis registry still points at gw-B (stale)
    await alice.send("sent while gw-B is down", to="bob")
    await wait_for(lambda: bob3.connected.is_set() and bob3.gateway == "gw-A")
    print(f"   bob reconnected to {bob3.gateway} (backoff + jitter)")
    await wait_for(lambda: any(m["body"] == "sent while gw-B is down" for m in bob3.messages[DM].values()))
    show(bob3, DM)

    # ------------------------------------------------------------------- 6
    title("6. Group chat: alice, bob, carol (carol offline)")
    g = "group:weekend"
    await alice.create_group(g, ["bob", "carol"])
    await asyncio.sleep(0.2)
    await alice.send("BBQ on Saturday?", conv_id=g)
    await wait_for(lambda: len(bob3.messages[g]) == 1)
    await asyncio.sleep(0.2)
    print(f"   status for alice (carol offline): {alice.status(g, 1)}  receipts={dict(alice.receipts[g])}")
    carol = ChatClient("carol", [A]).start()
    await wait_for(lambda: len(carol.messages[g]) == 1)
    await wait_for(lambda: alice.status(g, 1) == "delivered")
    print(f"   carol online -> status: {alice.status(g, 1)}")

    title("Done")
    for c in (alice, bob3, carol):
        await c.close()
    await gw_a.stop()
    store.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.WARNING, format="%(message)s")
    asyncio.run(main())
