# ChatSystemDesign: a real-time chat system in Python

Runnable code that models a real chat architecture at small scale:
**WebSocket Gateway + Redis (Pub/Sub, counters, dedup, presence) + Message Store + Client SDK**.

```
pip install -r requirements.txt
python demo.py                      # 6 scenarios: cross-gateway, receipts, offline, retry, crash, group
python bench.py --users 1000        # load test, reports p50/p95/p99 at each load level
```

| File | Role |
|---|---|
| `chat/gateway.py` | WebSocket server: holds connections, heartbeat, Pub/Sub subscription, backpressure |
| `chat/service.py` | Write path (seq, idempotency, persist, ack), fan-out, receipts, sync |
| `chat/storage.py` | Message persistence (SQLite standing in for Cassandra), receipts as watermarks |
| `chat/client.py`  | Outbox, reconnect with backoff + jitter, ordering by seq, gap detection, batched acks |
| `run_gateway.py` / `cli.py` | Run gateways as separate processes (needs a real Redis) + chat by hand |

---

## 0. Back-of-the-envelope estimates

Assume 50M DAU, 40 messages per user per day, and 20% online at the same time at peak:

| Quantity | Math | Result |
|---|---|---|
| Average messages/sec | 50M × 40 / 86,400 | ~23K msg/s |
| Peak messages/sec | × 3 | **~70K msg/s of writes** |
| Concurrent connections | 50M × 20% | **~10M WebSockets** |
| Storage | 2B messages × ~200 B | ~400 GB/day → ~150 TB/year (before replication) |
| Number of gateways | 10M / ~50K conns per node | ~200 nodes (Go/Erlang can do 500K–1M per node) |

→ These are two very different problems: **keeping 10M connections open** (costs RAM and file descriptors, little CPU)
and **durably writing 70K messages/s in the right order** (costs I/O). The architecture splits them into two separate layers.

## Overall architecture

```
 Client ──WSS──┐                       ┌─────────────── Redis Cluster ───────────────┐
 Client ──WSS──┤   L4 Load Balancer    │ conns:{user} -> {conn_id: gw}  (presence)   │
 Client ──WSS──┘          │            │ seq:{conv}     INCR            (ordering)   │
                          ▼            │ dedup:{u}:{id} SET NX EX       (idempotent) │
          ┌──────────┐ ┌──────────┐    │ channel gw:{gateway}           (Pub/Sub)    │
          │ Gateway A│ │ Gateway B│ ◄──┴──────────────────────────────────────────────┘
          │ (stateful│ │          │
          │  WS conn)│ │          │──► Chat Service (stateless) ──► Message Store
          └──────────┘ └──────────┘          │                     (Cassandra: PK conv_id, CK seq)
                                             └──► Push service (APNs/FCM) for offline users
```

Flow of one message (Alice@gw-A → Bob@gw-B); see `ChatService.send` + `Gateway._dispatch`:

1. Alice sends `{type: send, client_msg_id, to, text}`. The message goes into the client's **outbox** first.
2. Gateway A → service: check `dedup:{alice}:{client_msg_id}` (if already processed, return the old ack).
3. `INCR seq:{conv}` → seq = 42 (the total order within the conversation).
4. **Write to the DB**, and only then **ack** Alice → ✓ (sent). The client removes the message from its outbox.
5. Fan-out: `HGETALL conns:{bob}` → Bob is on gw-B → `PUBLISH gw:gw-B {...}`.
6. Gateway B receives it and pushes it down Bob's socket. Bob acks `delivered seq=42` → Alice sees ✓✓.

---

## Q1. How do you keep the connection between client and server alive?

- **WebSocket over TLS**, one long-lived connection per device. The handshake is HTTP followed by `Upgrade`;
  after that it's full-duplex, and each frame adds only 2–14 bytes of header.
- **Heartbeat** (`ping_interval=20` in `gateway.py`): TCP doesn't tell you when a phone loses signal
  or when a NAT/LB silently drops an idle connection. Periodic ping/pong both detects dead connections
  (so resources get cleaned up) and keeps the NAT mapping alive. Mobile apps often use 30–60 s to save battery.
- **Presence registry with a TTL** (`Router.register/refresh`): `conns:{user}` expires after 30 s unless the
  gateway refreshes it → if a gateway dies, its registry entries clean themselves up within 30 s. Refreshes are
  batched with a pipeline: 1 round-trip for thousands of users, not 1 command per user.
- **Reconnect with exponential backoff + jitter** (`ChatClient._run`): when a gateway with 50K connections dies,
  if all 50K clients reconnect at the same instant, the remaining gateways get knocked over by the "thundering herd".
  Jitter spreads the reconnects out over time.
- **Reconnecting = syncing again**: `hello` carries `cursors` (the highest seq the client has for each conv),
  and the server returns whatever is missing. This is what makes a dropped connection NOT lose messages.

## Q2. When should you use WebSocket instead of HTTP polling?

| | Short polling | Long polling | SSE | WebSocket |
|---|---|---|---|---|
| Direction | client→server | client→server | server→client | **bidirectional** |
| Latency | up to 1 poll interval | low | low | **lowest** |
| Overhead per message | a full request (~500 B–1 KB of headers), and most responses are empty | 1 request per message | small | **2–14 B** |
| Server load when idle | very high (10M users × poll every 2 s = 5M mostly useless req/s) | medium | low | low |
| Infrastructure | simplest, stateless | somewhat complex | easy, plain HTTP | stateful, the LB must support it |

**Use WebSocket when** you need continuous two-way traffic, low latency and frequent messages
(chat, typing indicators, games, collaborative editing).

**Polling is still reasonable when** updates are rare (a dashboard refreshing once a minute, checking a job's status),
the client can't keep a connection open for long, or as a fallback when a corporate network blocks WebSockets.
**SSE** fits when only the server needs to push (notification feeds, log streams, streaming LLM tokens).

In practice, chat apps use **WebSocket while the app is open + push notifications (APNs/FCM) while it's in the background**,
because iOS/Android don't let background apps keep a socket open.

## Q3. How do you make sure messages aren't lost when the recipient is offline?

Principle: **the DB is the source of truth; Pub/Sub is only a shortcut.**

1. **Persist first, ack second** (`ChatService.send`): the ack goes out only after the message is in the DB.
   If the server crashes before the write finishes → the client gets no ack → the message is still in the outbox → it's resent.
2. **Client outbox + retry**: a message leaves the outbox only when it's acked. On reconnect, the whole outbox is resent.
3. **Idempotency** (`client_msg_id`): retries easily create duplicates (e.g. the server wrote the message, then the ack was lost).
   Duplicates are blocked at two layers: Redis `dedup:*` (fast) and `UNIQUE(sender, client_msg_id)` in the DB (certain).
   Demo scenario 4: sending 3 times yields the same `seq=5`, and Bob receives it only once.
4. **Recipient offline**: fan-out finds `conns:{bob}` empty → sends a push notification. The message is already in the DB.
   When Bob comes back online → `initial_sync` returns every message with `seq > cursor`. (Demo scenario 3.)
5. **Redis Pub/Sub is at-most-once**: if a gateway dies exactly while a message is being published, the shortcut loses it.
   That's fine: the client syncs on reconnect, or notices a **seq gap** and syncs proactively. (Demo scenario 5:
   gw-B crashes, the registry still points at gw-B so the publish goes nowhere, yet Bob still gets everything.)

→ Put together: **at-least-once delivery + client dedupe by (conv, seq) = effectively exactly-once**
from the user's point of view. "True" exactly-once in a distributed system is impossible; you get it
through at-least-once + idempotency.

## Q4. How do you handle message ordering and Delivered/Read status?

**Ordering**:
- **Don't sort by timestamp**: client clocks are wrong, server clocks on different nodes drift apart too
  (clock skew), and when two messages share the same millisecond you can't tell which came first.
- Use a **per-conversation sequence number** assigned by the server (`INCR seq:{conv}`, atomic).
  You only need ordering *within a conversation*, not a global order, which is what makes it scale:
  each conv has its own "single writer".
- The gateway processes each connection's frames **sequentially** → two messages A sends back to back get increasing seqs.
- The client stores messages by seq, **displays them by seq** (not by arrival order), dedupes by seq,
  and detects **gaps** (got #7 but only has up to #5 → `sync after=5`).
- seq can have "holes" (Redis handed out a seq but the DB write failed). That's acceptable: seq only needs to be
  *increasing*, not *contiguous*.

**Delivered/Read as watermarks** (`storage.advance_receipt`):
- Each `(conv, user)` stores just 2 numbers, `delivered_seq` and `read_seq`, meaning "I have received/read **every message ≤ seq**".
- 1 ack covers N messages, and 1 row replaces N rows. When 100 messages arrive in a burst, the client batches (debounces 50 ms)
  them into **1** ack frame. Without this, receipt traffic could exceed message traffic.
- Watermarks **only go up** (`max(old, new)`): late, duplicate or out-of-order acks are all harmless.
- `read` implies `delivered`. In a group, a message is ✓✓ when `min(delivered of the other members) ≥ seq`.
- Very large groups (more than ~500 people): turn off detailed receipts or only show counts, because every ack has to fan out to the whole group.

## Q5. How does the architecture change with millions of concurrent connections?

**Separate stateful from stateless.** Gateways only hold sockets and do no heavy logic. All logic lives
in stateless services that scale horizontally by adding nodes. That's why the code splits `gateway.py` and `service.py`.

| Problem | Single server | Millions of connections |
|---|---|---|
| Recipient is on another server | doesn't exist | Registry `conns:{user}` + Pub/Sub **per gateway** (1 channel per gateway, many users batched per publish) |
| Writing messages | write straight to the DB | Gateway → **Kafka** (partition key = `conv_id` → ordering within a partition + a buffer against spikes) → consumers write to Cassandra |
| Allocating seq | 1 counter | Redis Cluster sharded by `conv_id`, or the consumer of each Kafka partition assigns it (single writer) |
| Storage | SQL | Cassandra/ScyllaDB, `PRIMARY KEY ((conv_id), seq)`, write-heavy, cheap range scans |
| Large groups | send to each person | Async fan-out via workers. Huge groups/channels: **fan-out on read** (clients pull) instead of on write |
| Presence (online/last seen) | broadcast | Only send it to people who have a chat with you open, throttled. Never broadcast to the whole contact list |
| Deploying/restarting gateways | doesn't matter | **Drain** connections gradually + reconnect jitter, so 50K clients don't pile onto another node at once |
| Load balancer | not needed | L4 (TCP), `least-connections`. Connections are long-lived, so round-robin easily becomes unbalanced |
| Multi-region | no | Gateways close to users (edge); each conv has a "home region" to keep ordering |

**Limits of a single gateway node** (OS tuning): `ulimit -n` (file descriptors), the ephemeral port range,
RAM per connection (Python ~20–50 KB, Go ~10 KB, Erlang ~2–5 KB: WhatsApp once held ~2M connections per server with Erlang),
and TLS termination is CPU-heavy at handshake time (a reconnect storm = a CPU spike).

## Measurements: `bench.py` results (one Python process, Windows, 1000 connections)

```
rate   100/s | p50    6.8ms  p95   15.3ms  p99   19.5ms
rate   200/s | p50    9.0ms  p95   24.0ms  p99   35.2ms
rate   400/s | p50   13.7ms  p95   42.2ms  p99   60.3ms
rate   800/s | p50 2445.7ms  p95 2961.7ms  p99 2981.2ms   <- past capacity
rate  1600/s | p50 6518.5ms  p95 7013.9ms  p99 7414.6ms
```

Performance lessons:
- **Latency doesn't grow linearly.** Below capacity (~500–700 msg/s for this setup) latency is tens of ms.
  Past it, queues grow and latency jumps to seconds (queueing theory: as ρ → 1, waiting time → ∞).
  That's why real systems run at ~50–70% of capacity and use **backpressure/rate limits** to stay below the knee.
- **Always measure p99, not just the average.** At 400/s, p95 is already 3× p50.
- **Load tests must be open-loop** (send on a fixed schedule). The first version of the bench had every client send
  continuously and reported p50 = 4 s. Profiling showed the CPU was almost idle: it was all queueing time, not slow code.
- The bottleneck here: one Python process runs 1000 clients + 2 gateways + fakeredis (pure Python) + SQLite.
  Splitting processes (`run_gateway.py` + a real Redis), using `uvloop` (Linux), or running several workers per machine are the next steps to scale.

## Extension exercises

1. Replace `store.insert_message` with producing to Kafka (or Redis Streams + a consumer group), then re-run the bench.
2. Add a **typing indicator**: ephemeral, NOT stored in the DB, only sent over Pub/Sub. Why is it fine to lose it?
3. **Group commit**: batch multiple messages into one SQLite transaction every 5 ms. Compare throughput against latency.
4. Per-user rate limiting (a token bucket in Redis) to block spam and protect capacity.
5. Run 2 `run_gateway.py` + a real Redis, open 2 `cli.py`, then `kill -9` one gateway mid-chat.
6. Cache `members(conv_id)` in the service's memory (short TTL). Measure how much the bench improves, and what the trade-off is.
