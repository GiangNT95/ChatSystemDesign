# ChatSystemDesign — thiết kế hệ thống nhắn tin thời gian thực (Python)

Code chạy được, mô phỏng đúng kiến trúc thật ở quy mô nhỏ:
**WebSocket Gateway + Redis (Pub/Sub, counter, dedup, presence) + Message Store + Client SDK**.

```
pip install -r requirements.txt
python demo.py                      # 6 kịch bản: cross-gateway, receipt, offline, retry, crash, group
python bench.py --users 1000        # load test, đo p50/p95/p99 theo từng mức tải
```

| File | Vai trò |
|---|---|
| `chat/gateway.py` | WebSocket server, giữ kết nối, heartbeat, subscribe Pub/Sub, backpressure |
| `chat/service.py` | Write path (seq, idempotency, persist, ack), fan-out, receipts, sync |
| `chat/storage.py` | Message persistence (SQLite thay cho Cassandra), receipt dạng watermark |
| `chat/client.py`  | Outbox, reconnect + backoff/jitter, sắp xếp theo seq, phát hiện gap, gom ack |
| `run_gateway.py` / `cli.py` | Chạy nhiều gateway ở nhiều process (cần Redis thật) + chat tay |

---

## 0. Ước lượng quy mô (back-of-the-envelope)

Giả sử 50M DAU, mỗi người 40 tin/ngày, 20% online cùng lúc lúc cao điểm:

| Đại lượng | Tính | Kết quả |
|---|---|---|
| Tin/giây trung bình | 50M × 40 / 86 400 | ~23K msg/s |
| Tin/giây cao điểm | × 3 | **~70K msg/s ghi** |
| Kết nối đồng thời | 50M × 20% | **~10M WebSocket** |
| Dung lượng | 2B tin × ~200 B | ~400 GB/ngày → ~150 TB/năm (chưa replica) |
| Số gateway | 10M / ~50K conn/node | ~200 node (Go/Erlang được 500K–1M/node) |

→ Hai bài toán khác hẳn nhau: **giữ 10M kết nối mở** (tốn RAM/file descriptor, ít CPU)
và **ghi 70K tin/s bền vững, đúng thứ tự** (tốn I/O). Kiến trúc tách chúng ra làm hai tầng riêng.

## Kiến trúc tổng thể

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
                                             └──► Push service (APNs/FCM) cho user offline
```

Luồng gửi 1 tin (Alice@gw-A → Bob@gw-B), xem `ChatService.send` + `Gateway._dispatch`:

1. Alice gửi `{type: send, client_msg_id, to, text}`. Tin nằm trong **outbox** phía client trước đã.
2. Gateway A → service: kiểm tra `dedup:{alice}:{client_msg_id}` (đã xử lý rồi thì trả lại ack cũ).
3. `INCR seq:{conv}` → seq = 42 (thứ tự toàn cục trong conversation).
4. **Ghi DB**, rồi mới **ack** cho Alice → ✓ (sent). Client xoá tin khỏi outbox.
5. Fan-out: `HGETALL conns:{bob}` → bob ở gw-B → `PUBLISH gw:gw-B {...}`.
6. Gateway B nhận, đẩy xuống socket của Bob. Bob ack `delivered seq=42` → Alice thấy ✓✓.

---

## Q1. Làm thế nào để duy trì kết nối giữa Client và Server?

- **WebSocket over TLS**, một kết nối dài hạn mỗi thiết bị. Handshake bằng HTTP rồi `Upgrade`,
  sau đó hai chiều full-duplex, mỗi frame chỉ thêm 2–14 byte header.
- **Heartbeat** (`ping_interval=20` trong `gateway.py`): TCP không tự báo khi điện thoại mất sóng
  hay NAT/LB âm thầm cắt kết nối idle. Ping/pong định kỳ vừa phát hiện kết nối chết
  (dọn tài nguyên), vừa giữ cho NAT không xoá mapping. Mobile thường dùng 30–60 s để tiết kiệm pin.
- **Presence/registry có TTL** (`Router.register/refresh`): `conns:{user}` hết hạn sau 30 s nếu gateway
  không refresh → gateway chết thì sau tối đa 30 s registry tự sạch. Refresh gom bằng pipeline:
  1 round-trip cho hàng nghìn user, không phải 1 lệnh/user.
- **Reconnect có exponential backoff + jitter** (`ChatClient._run`): khi một gateway 50K kết nối sập,
  nếu 50K client cùng reconnect ngay lập tức thì gateway còn lại bị "thundering herd" đánh sập theo.
  Jitter rải đều chúng ra theo thời gian.
- **Kết nối nối lại = sync lại**: `hello` mang theo `cursors` (seq lớn nhất client có cho mỗi conv),
  server trả phần còn thiếu. Đây là cơ chế giúp mất kết nối KHÔNG làm mất tin.

## Q2. Khi nào nên dùng WebSocket thay vì HTTP Polling?

| | Short polling | Long polling | SSE | WebSocket |
|---|---|---|---|---|
| Chiều | client→server | client→server | server→client | **hai chiều** |
| Độ trễ | tới 1 chu kỳ poll | thấp | thấp | **thấp nhất** |
| Overhead/tin | request đầy đủ (~500 B–1 KB header) + phần lớn trả rỗng | 1 request/tin | nhỏ | **2–14 B** |
| Tải server khi idle | rất cao (10M user × poll 2 s = 5M req/s gần như vô ích) | trung bình | thấp | thấp |
| Hạ tầng | đơn giản nhất, stateless | hơi phức tạp | dễ, qua HTTP | stateful, LB phải hỗ trợ |

**Dùng WebSocket khi**: cần hai chiều liên tục, độ trễ thấp, tần suất tin cao
(chat, typing indicator, game, collaborative editing).

**Polling vẫn hợp lý khi**: cập nhật thưa (dashboard refresh mỗi phút, kiểm tra trạng thái job),
client không giữ được kết nối lâu, hoặc làm fallback khi mạng công ty chặn WebSocket.
**SSE** hợp khi chỉ cần server đẩy xuống (notification feed, stream log, stream token LLM).

Thực tế, ứng dụng chat dùng **WebSocket khi app đang mở + Push notification (APNs/FCM) khi app ở nền**,
vì iOS/Android không cho app nền giữ socket.

## Q3. Làm sao đảm bảo tin nhắn không bị mất khi người nhận offline?

Nguyên tắc: **DB là nguồn sự thật, Pub/Sub chỉ là đường tắt.**

1. **Persist trước, ack sau** (`ChatService.send`): ack chỉ gửi về sau khi tin đã nằm trong DB.
   Server crash trước khi ghi xong → client không nhận ack → tin còn trong outbox → gửi lại.
2. **Outbox + retry phía client**: tin chỉ rời outbox khi có ack. Reconnect là gửi lại toàn bộ outbox.
3. **Idempotency** (`client_msg_id`): retry dễ sinh tin trùng (ví dụ server ghi xong rồi mất ack).
   Chặn trùng hai lớp: Redis `dedup:*` (nhanh) và `UNIQUE(sender, client_msg_id)` trong DB (chắc chắn).
   Demo kịch bản 4: gửi lại 3 lần thì ra cùng `seq=5`, Bob chỉ nhận 1 lần.
4. **Người nhận offline**: fan-out thấy `conns:{bob}` rỗng → gửi push notification. Tin vẫn nằm sẵn trong DB.
   Bob online lại → `initial_sync` trả mọi tin có `seq > cursor`. (Demo kịch bản 3.)
5. **Redis Pub/Sub là at-most-once**: gateway chết đúng lúc publish thì tin mất trên đường tắt.
   Không sao: client reconnect thì sync, hoặc thấy **gap seq** thì chủ động sync. (Demo kịch bản 5:
   gw-B crash, registry vẫn trỏ vào gw-B nên publish rơi vào hư không, Bob vẫn nhận đủ.)

→ Gộp lại: **at-least-once delivery + client dedupe theo (conv, seq) = effectively exactly-once**
từ góc nhìn người dùng. Exactly-once "thật" trong hệ phân tán là không thể; người ta đạt nó
bằng at-least-once + idempotency.

## Q4. Xử lý thứ tự tin nhắn và trạng thái Delivered/Read thế nào?

**Thứ tự**:
- **Không dùng timestamp** để sắp xếp: đồng hồ client sai lệch, đồng hồ server ở nhiều node cũng lệch nhau
  (clock skew), hai tin cùng millisecond thì không biết cái nào trước.
- Dùng **sequence number theo từng conversation**, do server cấp (`INCR seq:{conv}`, atomic).
  Chỉ cần thứ tự *trong một conversation*, không cần thứ tự toàn cục, nên mới scale được:
  mỗi conv có "một người ghi" (single writer) riêng.
- Gateway xử lý frame của mỗi connection **tuần tự** → hai tin A gửi liên tiếp sẽ có seq tăng dần.
- Client lưu theo seq, **hiển thị theo seq** (không theo thứ tự nhận), dedupe theo seq,
  và phát hiện **gap** (nhận #7 mà mới có #5 thì `sync after=5`).
- Seq có thể có "lỗ" (Redis cấp seq nhưng ghi DB lỗi). Như vậy chấp nhận được: seq chỉ cần
  *tăng dần*, không cần *liên tục*.

**Delivered/Read dạng watermark** (`storage.advance_receipt`):
- Mỗi `(conv, user)` chỉ lưu 2 số `delivered_seq`, `read_seq`, nghĩa là "tôi đã nhận/đọc **mọi tin ≤ seq**".
- 1 ack phủ N tin, 1 row thay cho N row. 100 tin đến dồn dập thì client gom (debounce 50 ms)
  thành **1** frame ack. Không làm vậy thì traffic receipt có thể lớn hơn traffic tin.
- Watermark **chỉ tăng** (`max(old, new)`): ack đến trễ, trùng hay sai thứ tự đều vô hại.
- `read` kéo theo `delivered`. Trong group, tin là ✓✓ khi `min(delivered của các thành viên khác) ≥ seq`.
- Group rất lớn (>~500 người): tắt receipt chi tiết hoặc chỉ đếm, vì mỗi ack phải fan-out ra cả nhóm.

## Q5. Kiến trúc thay đổi ra sao khi có hàng triệu kết nối đồng thời?

**Tách stateful và stateless.** Gateway chỉ giữ socket, không làm logic nặng. Mọi logic nằm
ở service stateless, scale ngang bằng cách thêm node. Đó là lý do code tách `gateway.py` và `service.py`.

| Vấn đề | Một server | Hàng triệu kết nối |
|---|---|---|
| Người nhận ở server khác | không có | Registry `conns:{user}` + Pub/Sub **theo gateway** (1 kênh/gateway, gộp nhiều user/lần publish) |
| Ghi tin | ghi thẳng DB | Gateway → **Kafka** (partition key = `conv_id` → thứ tự trong partition + buffer chống spike) → consumer ghi Cassandra |
| Cấp seq | 1 counter | Redis Cluster shard theo `conv_id`, hoặc consumer của partition Kafka tự cấp (single writer) |
| Lưu trữ | SQL | Cassandra/ScyllaDB, `PRIMARY KEY ((conv_id), seq)`, write-heavy, range scan rẻ |
| Group lớn | gửi từng người | Fan-out bất đồng bộ qua worker. Group cực lớn/channel: **fan-out on read** (client kéo về) thay vì on write |
| Presence (online/last seen) | broadcast | Chỉ gửi cho người đang mở chat với mình, có throttle. Không broadcast cho toàn bộ danh bạ |
| Deploy/restart gateway | không quan trọng | **Drain** dần kết nối + jitter reconnect, tránh 50K client đổ sang node khác cùng lúc |
| Load balancer | không cần | L4 (TCP), `least-connections`. Kết nối dài nên round-robin dễ lệch tải |
| Đa vùng | không | Gateway ở gần user (edge), mỗi conv có "home region" để giữ thứ tự |

**Giới hạn của một node gateway** (tuning OS): `ulimit -n` (file descriptor), dải ephemeral port,
RAM cho mỗi kết nối (Python ~20–50 KB, Go ~10 KB, Erlang ~2–5 KB: WhatsApp từng giữ ~2M kết nối/server bằng Erlang),
TLS termination tốn CPU lúc handshake (reconnect storm = CPU spike).

## Đo đạc: kết quả `bench.py` (1 process Python, Windows, 1000 kết nối)

```
rate   100/s | p50    6.8ms  p95   15.3ms  p99   19.5ms
rate   200/s | p50    9.0ms  p95   24.0ms  p99   35.2ms
rate   400/s | p50   13.7ms  p95   42.2ms  p99   60.3ms
rate   800/s | p50 2445.7ms  p95 2961.7ms  p99 2981.2ms   <- vượt capacity
rate  1600/s | p50 6518.5ms  p95 7013.9ms  p99 7414.6ms
```

Bài học về performance:
- **Latency không tăng tuyến tính.** Dưới capacity (~500–700 msg/s cho setup này) latency vài chục ms.
  Vượt qua là hàng đợi phình ra và latency nhảy lên vài giây (queueing theory: ρ → 1 thì thời gian chờ → ∞).
  Vì vậy hệ thống thật chạy ở ~50–70% capacity và có **backpressure/rate limit** để không vượt điểm gãy.
- **Luôn đo p99, không chỉ trung bình.** p95 ở 400/s đã gấp 3 lần p50.
- **Load test phải open-loop** (bắn theo lịch cố định). Bản đầu của bench cho mỗi client gửi liên tục
  nên ra p50 = 4 s. Profile cho thấy CPU gần như rảnh: toàn bộ là thời gian xếp hàng, không phải code chậm.
- Bottleneck ở đây: một process Python chạy cả 1000 client + 2 gateway + fakeredis (Python thuần) + SQLite.
  Tách process (`run_gateway.py` + Redis thật), dùng `uvloop` (Linux), hoặc nhiều worker mỗi máy là cách scale tiếp.

## Bài tập mở rộng (gợi ý tự làm)

1. Thay `store.insert_message` bằng produce vào Kafka (hoặc Redis Streams + consumer group) rồi đo lại bench.
2. Thêm **typing indicator**: ephemeral, KHÔNG lưu DB, chỉ đi qua Pub/Sub. Vì sao mất cũng không sao?
3. **Group commit**: gom nhiều tin vào một transaction SQLite trong 5 ms. So sánh throughput với latency.
4. Rate limit mỗi user (token bucket trong Redis) để chặn spam và bảo vệ capacity.
5. Chạy 2 `run_gateway.py` + Redis thật, mở 2 `cli.py`, rồi `kill -9` một gateway khi đang chat.
6. Cache `members(conv_id)` trong RAM của service (TTL ngắn). Đo xem bench tăng bao nhiêu và đánh đổi là gì.
