# Giao thức portpool v1

> Trạng thái: **đã duyệt 25/12/2026**. Các quyết định chính nằm ở [README](../README.md#các-quyết-định-chính).

Tài liệu này mô tả cách `portpool agent` (chạy trên máy worker) nói chuyện với `portpool gateway` (nhận request từ client).

## 1. Khái niệm

| Từ | Nghĩa |
|---|---|
| **Gateway** | Nhận request HTTP từ client, chọn worker và chuyển request đi |
| **Agent** | Chạy trên máy worker, kết nối ra gateway, chuyển request vào port local |
| **Service** | Một dịch vụ HTTP, ví dụ `tts`. Nhiều agent có thể cùng cung cấp một service |
| **Phiên** | Một kết nối đang sống giữa một agent và gateway |
| **Cap** | Số request tối đa một service trên một agent xử lý cùng lúc |
| **Limit** | Giới hạn chung cho nhiều service trên cùng một agent, ví dụ các service dùng chung GPU |
| **Route** | Domain, có thể kèm đường dẫn, dẫn tới một service. Chỉ gateway biết |
| **Slot** | Một chỗ trong cap. Mỗi request đang chạy giữ một slot |

Tên agent, service và limit chỉ gồm `a-z`, `0-9`, `-`, dài 1–32 ký tự.

## 2. Các lớp truyền tải

```
HTTP/1.1 của từng request
yamux          nhiều stream trên một kết nối
WebSocket      tin nhắn nhị phân
TLS            do nginx/Caddy phía trước gateway đảm nhận
TCP 443
```

- Agent luôn là bên gọi ra. Máy worker không cần IP public hay mở port.
- Trong v1, mỗi agent dùng **một** kết nối cho tất cả service.
- WebSocket chỉ dùng để chở byte, ranh giới giữa các tin nhắn không có ý nghĩa. Mỗi tin nhắn tối đa 1 MiB.
- Agent là yamux client, gateway là yamux server. Tắt keepalive của yamux, việc phát hiện mất kết nối do `ping` ở mục 5 lo.

## 3. Mở kết nối

Agent gửi:

```http
GET /connect HTTP/1.1
Host: gw.example.com
Upgrade: websocket
Connection: Upgrade
Sec-WebSocket-Protocol: portpool.v1
Authorization: Bearer pp_worker1_<phần bí mật>
```

Gateway trả lời:

| Mã | Khi nào | Agent làm gì |
|---|---|---|
| `101` | Token đúng, phiên bản hỗ trợ | Mở stream điều khiển |
| `401` | Token sai hoặc đã bị thu hồi | Ghi log lỗi, thử lại sau 60 giây |
| `426` | Không hỗ trợ phiên bản giao thức | Ghi log phiên bản gateway hỗ trợ, thử lại sau 60 giây |
| Khác | Lỗi mạng, gateway đang khởi động | Thử lại theo mục 9 |

Agent có token bằng lệnh `portpool join`, xem [mục 12](#12-tham-gia-bằng-một-lệnh).

**Token** có dạng `pp_<tên agent>_<32 byte ngẫu nhiên, base64url>`. Tên agent lấy từ token, agent không tự khai tên. Gateway chỉ lưu SHA-256 của cả chuỗi token và so sánh theo kiểu thời gian không đổi.

## 4. Stream điều khiển

Stream đầu tiên do agent mở là stream điều khiển. Agent không mở stream nào khác. Stream này đóng thì phiên kết thúc.

Mỗi tin là một object JSON trên một dòng, kết thúc bằng `\n`, tối đa 64 KiB. Mọi tin đều có trường `type`. Bên nhận **bỏ qua** `type` và trường mà nó không biết, nhờ vậy có thể thêm tính năng mà không phải tăng phiên bản.

### 4.1 `hello` (agent → gateway)

Phải gửi trong 10 giây sau khi mở kết nối.

```json
{
  "type": "hello",
  "agent_version": "0.1.0",
  "instance_id": "01JFX3Q0M8Z5V7K2C9T4R6W1YB",
  "seq": 1,
  "limits": { "gpu": 4 },
  "services": {
    "tts": { "cap": 12, "ready": true },
    "whisper": { "cap": 2, "limit": "gpu", "ready": true },
    "image": { "cap": 3, "limit": "gpu", "rps": 1, "ready": false }
  }
}
```

| Trường | Bắt buộc | Nghĩa |
|---|---|---|
| `instance_id` | có | Sinh ngẫu nhiên mỗi lần agent khởi động, giữ nguyên khi nối lại |
| `seq` | có | Số thứ tự của bản khai báo, tăng dần trong một phiên |
| `limits` | không | Tên và tổng số slot của từng giới hạn chung |
| `services.*.cap` | có | Số request đồng thời, từ 1 |
| `services.*.rps` | không | Số request bắt đầu mỗi giây, tính riêng cho agent này |
| `services.*.limit` | không | Tên một mục trong `limits` |
| `services.*.host` | không | Giá trị gateway phải đặt vào header `Host` |
| `services.*.ready` | có | Health check local đang đạt hay không |

Agent **không gửi** địa chỉ local (`to`). Gateway không cần biết và cũng không thể thay đổi địa chỉ đó.

### 4.2 `welcome` (gateway → agent)

```json
{
  "type": "welcome",
  "gateway_version": "0.1.0",
  "session_id": "s_7f3a9c",
  "agent": "worker1",
  "ping_interval_ms": 5000,
  "ping_timeout_ms": 15000,
  "seq": 1,
  "services": {
    "tts": { "accepted": true },
    "whisper": { "accepted": true },
    "image": { "accepted": false, "reason": "not_allowed" }
  }
}
```

Một service bị từ chối không ảnh hưởng service khác. `reason` là một trong:

| `reason` | Nghĩa |
|---|---|
| `not_allowed` | Token không có quyền với service này |
| `unknown_service` | Gateway chưa khai báo service này |
| `invalid` | Khai báo sai, ví dụ `limit` trỏ tới tên không tồn tại |

### 4.3 `update` và `update_ack`

Agent gửi `update` khi config được nạp lại hoặc trạng thái `ready` thay đổi. Tin này luôn chứa **toàn bộ** `limits` và `services` như `hello`, không gửi phần chênh lệch.

```json
{
  "type": "update",
  "seq": 2,
  "limits": { "gpu": 4 },
  "services": {
    "tts": { "cap": 8, "ready": true },
    "whisper": { "cap": 2, "limit": "gpu", "ready": false }
  }
}
```

```json
{
  "type": "update_ack",
  "seq": 2,
  "services": {
    "tts": { "accepted": true },
    "whisper": { "accepted": true }
  }
}
```

- Service không còn trong `update` thì ngừng nhận request mới. Request đang chạy vẫn làm nốt.
- Giảm cap thấp hơn số đang chạy thì không ngắt request nào, chỉ tạm ngừng giao thêm.
- Gateway cũng gửi `update_ack` với `seq` gần nhất khi quyền của agent thay đổi ở phía gateway.

### 4.4 `drain` và `drain_ack`

Agent gửi khi sắp tắt:

```json
{ "type": "drain" }
```

```json
{ "type": "drain_ack" }
```

Sau `drain_ack`, gateway không giao thêm request. Request tới agent trước `drain_ack` vẫn được xử lý bình thường. Agent chờ các request đang chạy xong, tối đa `shutdown_timeout`, rồi đóng kết nối.

### 4.5 `goaway` (gateway → agent)

Khi sắp tắt, gateway ngừng nhận client mới, làm nốt các request đang chạy và đang chờ (tối đa `shutdown_timeout`), rồi gửi:

```json
{ "type": "goaway", "reason": "shutdown", "retry_after_ms": 2000 }
```

Sau đó gateway đóng kết nối. Agent nối lại sau `retry_after_ms`.

### 4.6 `error` (gateway → agent)

Lỗi làm kết thúc phiên. Gateway đóng kết nối ngay sau tin này.

```json
{ "type": "error", "code": "agent_in_use", "message": "worker1 đang kết nối từ tiến trình khác", "retry_after_ms": 10000 }
```

| `code` | Nghĩa |
|---|---|
| `agent_in_use` | Token đang được một tiến trình khác dùng |
| `revoked` | Token vừa bị thu hồi |
| `protocol_error` | Tin sai định dạng, quá dài, hoặc không gửi `hello` kịp |

### 4.7 Một token, hai kết nối

Mỗi token chỉ dùng cho một agent đang chạy. Khi có kết nối thứ hai cùng token:

- **Cùng `instance_id`:** agent đang nối lại, kết nối mới thay kết nối cũ.
- **Khác `instance_id`:** gateway `ping` ngay kết nối cũ. Nếu 5 giây không có `pong` thì thay bằng kết nối mới, còn lại thì từ chối kết nối mới bằng `agent_in_use`.

Nhờ vậy, máy worker mất điện rồi bật lại sẽ vào được ngay, còn hai máy lỡ dùng chung token thì không liên tục đá nhau ra.

## 5. Phát hiện mất kết nối

Heartbeat là cách duy nhất gateway dùng để biết agent còn sống. Gateway không hỏi lại agent trước mỗi request.

Gateway gửi `ping` mỗi `ping_interval_ms` (mặc định 5 giây), agent trả `pong` cùng `id`:

```json
{ "type": "ping", "id": 42 }
```

```json
{ "type": "pong", "id": 42 }
```

| Tình huống | Phát hiện sau | Gateway làm gì |
|---|---|---|
| Tiến trình agent chết, máy tắt bình thường | Gần như ngay lập tức | Đóng phiên |
| Quá 2 giây chưa có `pong` | Tối đa khoảng 7 giây | **Tạm ngừng giao việc**, request đang chạy vẫn giữ. Có `pong` thì giao lại |
| Im lặng hoàn toàn quá `ping_timeout_ms` (mặc định 15 giây) | 15–20 giây | Đóng phiên, request đang chạy xử lý theo mục 8 |

- Mọi dữ liệu nhận từ agent đều tính là dấu hiệu còn sống, nên đường truyền đang bận tải file lớn không bị hiểu nhầm là chết.
- Agent không nhận gì từ gateway trong `ping_timeout_ms`: đóng phiên và nối lại.

## 6. Một request đi như thế nào

Mỗi request dùng một stream riêng do **gateway mở**.

```
Gateway                                   Agent                     Service local
  │ 1. mở stream, gửi dòng mở đầu ──────────▶│
  │    và request ngay sau đó ──────────────▶│ 2. kiểm tra cap, mở TCP ──▶│
  │◀────────────────────── 3. dòng trả lời ──│
  │                                          │ ──── chuyển nguyên byte ──▶│
  │◀──────────────────── 4. response HTTP ───│◀─── chuyển nguyên byte ────│
  │ 5. đóng stream                           │ đóng TCP                   │
```

**Bước 1.** Dòng mở đầu, tối đa 4 KiB:

```json
{ "service": "tts", "request_id": "01JFX4A7T2N8" }
```

Ngay sau dòng này gateway gửi request HTTP/1.1, **không chờ agent xác nhận**, nên không tốn thêm vòng mạng nào.

**Bước 3.** Agent trả một trong hai dạng trước khi gửi response:

```json
{ "ok": true }
```

```json
{ "ok": false, "code": "busy", "message": "tts đang dùng 12/12" }
```

| `code` | Nghĩa |
|---|---|
| `busy` | Đã đủ cap hoặc limit theo số đếm của agent |
| `not_ready` | Service đang không đạt health check |
| `unknown_service` | Agent không còn cung cấp service này |
| `connect_failed` | Không mở được kết nối tới port local trong 3 giây |

`ok: false` nghĩa là service **chưa nhận được gì**, nên gateway chuyển request sang worker khác một cách an toàn.

**Body lớn.** Để chuyển được sang worker khác, gateway phải còn giữ body:

- Body có `Content-Length` không quá `retry_body_max` (mặc định 1 MB): gateway đọc hết vào RAM trước khi xin slot, rồi gửi ngay như trên. Client mạng chậm vì vậy không giữ slot trong lúc tải lên.
- Body lớn hơn hoặc không rõ độ dài: gateway gửi dòng mở đầu, **chờ `ok: true`**, rồi mới chuyển request và body theo kiểu streaming. Trường hợp này tốn một vòng mạng, không đáng kể so với thời gian tải lên.

Agent xử lý hai trường hợp như nhau.

Mỗi stream đúng một request với `Connection: close`, trừ khi nâng cấp WebSocket. **Agent không đọc hiểu HTTP**, chỉ chuyển byte, vì vậy streaming, SSE và WebSocket chạy được mà không cần xử lý riêng. Một kết nối WebSocket giữ một slot suốt thời gian nó mở.

**Client hủy giữa chừng:** gateway đóng stream, agent đóng kết nối TCP tới service, slot được trả. Bình thường gateway không đóng stream trước khi nhận xong response, nên agent coi việc gateway đóng stream là tín hiệu dừng.

> Giới hạn đã biết: một số service vẫn tính tiếp sau khi kết nối bị đóng. Khi đó slot đã trả nhưng máy chưa rảnh thật. v1 chưa xử lý trường hợp này.

### Tìm service từ domain và đường dẫn

Gateway làm việc này trước khi chọn worker, nên agent không biết và không cần biết về route.

1. Tìm các route có domain trùng với `Host`, không phân biệt hoa thường, bỏ qua port.
2. Trong đó, chọn route có đường dẫn **dài nhất** khớp theo từng đoạn: `/tts` khớp `/tts` và `/tts/a`, không khớp `/ttsx`. Route không có đường dẫn khớp với mọi thứ.
3. Không có route nào khớp: trả `404 no_route`.
4. Nếu `strip_path` bật: cắt phần đã khớp, kết quả rỗng thì thành `/`. Query string giữ nguyên.

Để không ai vòng từ service này sang service khác, đường dẫn có đoạn `.` hoặc `..` (kể cả viết dạng `%2e`) bị từ chối với `400 bad_path`. Ngoài phần bị cắt, gateway giữ nguyên từng byte của đường dẫn: không giải mã `%2F`, không gộp `//`.

### Header

Gateway tự thêm các header chuẩn của một reverse proxy, không cần cấu hình:

| Header gửi tới service | Giá trị |
|---|---|
| `Host` | Giữ nguyên của client, trừ khi agent khai báo `host` |
| `X-Forwarded-For` | Chuỗi IP đi qua. Nối thêm nếu request đến từ `trusted_proxies`, còn lại chỉ ghi IP kết nối tới |
| `X-Real-IP` | IP client: IP đầu tiên tính từ phải sang của `X-Forwarded-For` không thuộc `trusted_proxies` |
| `X-Forwarded-Proto`, `X-Forwarded-Host`, `X-Forwarded-Port` | Giao thức, domain, port client dùng |
| `X-Forwarded-Prefix` | Phần đường dẫn đã cắt, chỉ có khi thật sự cắt |
| `X-Request-Id` | Giữ nguyên nếu đến từ `trusted_proxies`, còn lại tạo mới. Có cả trong response |

- Giá trị client tự gửi cho các header trên, `Forwarded` và `X-Portpool-*` **bị xóa** nếu không đến từ `trusted_proxies`, để không giả được IP.
- Các header hop-by-hop (`Connection`, `Keep-Alive`, `Transfer-Encoding`, `TE`, `Upgrade`...) được xử lý riêng ở từng chặng theo chuẩn HTTP, trừ khi nâng cấp WebSocket.
- Không thêm `Via`, giống mặc định của nginx, vì nginx ở máy worker thấy `Via` sẽ tắt gzip.

## 7. Chọn worker và hàng đợi

Một agent nhận được request của service `S` khi thỏa **tất cả**:

1. `S` được chấp nhận và `ready`; agent không ở trạng thái `drain`.
2. Số request `S` đang chạy trên agent nhỏ hơn `cap`.
3. Nếu có `limit`: tổng request của mọi service dùng limit đó nhỏ hơn giá trị limit.
4. Nếu có `rps`: còn lượt trong giây hiện tại.

Trong các agent đủ điều kiện, chọn agent có mức tải thấp nhất:

```
tải = max( đang chạy của S / cap ,  đang dùng của limit / tổng limit )
```

Bằng nhau thì chọn agent lâu chưa được giao việc nhất.

**Gateway tự đếm** slot của cả cap và limit, vì mọi request đều đi qua nó. Slot bị giữ từ lúc chọn worker đến khi stream đóng ở cả hai phía. Agent cũng đếm riêng và trả `busy` nếu vượt, làm lớp chặn thứ hai. Request gọi thẳng vào port local, không qua gateway, thì cả hai đều không đếm được.

**Hàng đợi:** mỗi service có một hàng đợi, vào trước ra trước.

- Không agent nào còn slot: request vào hàng đợi, chờ tối đa `queue.timeout`.
- Hàng đợi đã đủ `queue.max`: từ chối ngay.
- Không có agent nào `ready`: chỉ chờ tối đa `queue.no_worker_timeout`, để bỏ qua các lần agent nối lại ngắn mà không giữ client quá lâu khi service thật sự ngừng.
- Slot của limit chung trống ra: ưu tiên request chờ lâu nhất trong các service dùng limit đó.
- Client ngắt kết nối khi đang chờ: bỏ khỏi hàng đợi.

## 8. Khi có lỗi

### Có gửi lại sang worker khác không

| Tình huống | Gửi lại |
|---|---|
| Agent trả `ok: false`, hoặc gateway chưa gửi request đi | **Luôn luôn** |
| Đã gửi request nhưng mất kết nối, hoặc quá 10 giây không có dòng trả lời, chưa nhận được header của response | **Chỉ khi** service có `retry: true` và body không quá `retry_body_max` |
| Đã nhận header của response | **Không bao giờ**, ngắt kết nối với client |
| Service quá thời gian `timeouts.first_byte` | **Không bao giờ** |
| Service trả 4xx hoặc 5xx | **Không bao giờ**, chuyển nguyên cho client |

Mỗi request được giao tối đa 3 lần. Khi giao lại, request giữ thứ tự cũ trong hàng đợi, và `queue.timeout` tính trên **tổng** thời gian đã chờ, không tính thời gian đang chạy.

Worker vừa trả `ok: false` hoặc không trả lời được tạm bỏ qua với service đó: 0,1 giây nếu `busy`, 1 giây với lỗi khác.

### Lỗi gateway trả cho client

| Mã | `code` | Khi nào |
|---|---|---|
| `400` | `bad_path` | Đường dẫn có đoạn `.` hoặc `..` |
| `400` | `body_read_failed` | Client im lặng quá `timeouts.idle` khi đang gửi body |
| `404` | `no_route` | Domain và đường dẫn không khớp service nào |
| `413` | `body_too_large` | Body vượt `max_body` |
| `502` | `worker_lost` | Worker mất kết nối và không được phép gửi lại |
| `502` | `worker_failed` | Đã thử đủ 3 lần vẫn không giao được |
| `503` | `no_worker` | Không có worker nào sẵn sàng |
| `503` | `queue_full` | Hàng đợi đầy |
| `503` | `queue_timeout` | Chờ quá lâu |
| `504` | `upstream_timeout` | Service không bắt đầu trả lời kịp |

Các lỗi `503` kèm `Retry-After: 5`. Mọi lỗi do gateway tạo ra có header `X-Portpool-Error: <code>` để phân biệt với lỗi của service, và body:

```json
{ "error": { "code": "queue_timeout", "message": "Tất cả worker đang bận", "request_id": "01JFX4A7T2N8" } }
```

## 9. Nối lại

- Chờ 1 giây, rồi gấp đôi mỗi lần, tối đa 30 giây. Cộng trừ ngẫu nhiên 20% để các agent không nối lại cùng lúc.
- Phiên sống được 60 giây thì đưa thời gian chờ về 1 giây.
- Gateway gửi `retry_after_ms` thì dùng giá trị đó cho lần kế tiếp.
- Agent không bao giờ tự thoát vì lỗi kết nối. Sửa token hoặc quyền ở gateway xong là agent tự vào lại.

## 10. Phiên bản

- Phiên bản giao thức nằm ở `Sec-WebSocket-Protocol` (`portpool.v1`), tách khỏi phiên bản phần mềm.
- Thêm trường hoặc thêm loại tin: giữ nguyên `v1`.
- Đổi nghĩa hoặc bỏ trường: tăng lên `v2`. Agent gửi danh sách các phiên bản nó hỗ trợ, gateway chọn bản cao nhất chung.
- Khi nâng cấp phiên bản giao thức: **nâng gateway trước**, agent sau.

## 11. Bảo mật

- Agent chỉ chấp nhận `wss://`. Dùng `ws://` phải bật `insecure: true`, trừ khi gateway ở loopback.
- Mã tham gia chỉ dùng được một lần và có hạn, token thật không bao giờ hiện trên dòng lệnh.
- Agent chỉ mở kết nối tới các địa chỉ `to` trong config của chính nó. Gateway không thể yêu cầu agent nối tới nơi khác.
- Token chỉ đăng ký được các service trong `allow`. Lộ token của `whisper` không chiếm được traffic của `tts`.
- Gateway và máy worker đều đọc được nội dung request. Chỉ chạy agent trên máy tin cậy.
- portpool không xác thực client cuối. Việc đó vẫn do service hoặc proxy phía trước làm.

## 12. Tham gia bằng một lệnh

Lệnh `portpool gen` ở gateway in ra một lệnh `portpool join <mã>` để dán vào máy worker.

**Mã tham gia** là `ppj_` cộng base64url của:

```json
{ "v": 1, "url": "wss://gw.example.com/connect", "agent": "worker1", "secret": "<32 byte ngẫu nhiên>" }
```

Mã không chứa token, chỉ dùng được một lần và mặc định hết hạn sau 1 giờ. Khi chạy `join`:

1. Agent tự sinh token, lưu xuống đĩa.
2. Agent gửi `POST /join` tới cùng địa chỉ với `/connect`, chỉ kèm **hash** của token:

```json
{ "code": "ppj_...", "token_hash": "sha256:..." }
```

3. Gateway kiểm tra mã, lưu hash vào `agents.yaml` và trả `200`:

```json
{ "agent": "worker1", "allow": ["tts"] }
```

4. Agent kết nối như mục 3.

- Mã sai, hết hạn hoặc đã dùng: trả `403`, agent báo lỗi rồi thoát.
- Gửi lại cùng mã với cùng `token_hash` vẫn được `200`, để không kẹt khi mất mạng đúng lúc nhận trả lời.
- `join` cho một agent đang có token: token cũ hết hiệu lực ngay khi mã mới được dùng.
