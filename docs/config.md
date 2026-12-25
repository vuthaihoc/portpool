# Config portpool

> Trạng thái: **đã duyệt 25/12/2026**. Giao thức tương ứng: [protocol.md](protocol.md).

Có hai file riêng, dùng với hai command của cùng một binary:

```bash
portpool gateway -c gateway.yaml
```

```bash
portpool agent -c agent.yaml
```

Nguyên tắc chia quyền: **agent** khai báo service chạy ở đâu và chịu được bao nhiêu. **Gateway** quyết định domain, đường dẫn, quyền, hàng đợi và cách gửi lại.

## 1. Quy tắc chung

- Định dạng YAML. Khóa không nhận ra là **lỗi**, để bắt được lỗi gõ nhầm như `capp: 10`.
- Thời gian viết dạng `500ms`, `20s`, `5m`. Dung lượng viết dạng `512KB`, `10MB`.
- `${VAR}` lấy từ biến môi trường, thiếu biến là lỗi. `${VAR:-mặc định}` dùng khi có thể thiếu.
- Tên agent, service, limit: `a-z`, `0-9`, `-`, dài 1–32 ký tự.

## 2. `agent.yaml`

```yaml
gateway: wss://gw.example.com/connect
token_file: agent.token

limits:
  gpu: 4

services:
  tts:
    to: http://127.0.0.1:8000
    cap: 12
    health: /up

  whisper:
    to: http://127.0.0.1:9000
    cap: 2
    limit: gpu

  image:
    to: http://192.168.1.70:7860
    cap: 3
    rps: 1
    limit: gpu
    host: image.local
    health:
      path: /health
      interval: 10s
      timeout: 3s
      fails: 3
```

### Cấp ngoài cùng

| Khóa | Mặc định | Nghĩa |
|---|---|---|
| `gateway` | bắt buộc | Địa chỉ kết nối, `wss://` |
| `token_file` | – | File chứa token, do `portpool join` tạo. Đường dẫn tính từ thư mục của `agent.yaml` |
| `token` | – | Ghi token trực tiếp, thường qua `${VAR}`. Phải có đúng một trong hai |
| `insecure` | `false` | Cho phép `ws://` tới địa chỉ không phải loopback |
| `shutdown_timeout` | `30s` | Thời gian chờ request đang chạy khi tắt |
| `log_level` | `info` | `debug`, `info`, `warn`, `error` |
| `limits` | – | Giới hạn chung: tên và tổng số slot |
| `services` | bắt buộc | Ít nhất một service |

### `services.<tên>`

| Khóa | Mặc định | Nghĩa |
|---|---|---|
| `to` | bắt buộc | `http://` hoặc `https://`, chỉ gồm host và port, không có đường dẫn. Có thể là máy khác trong LAN |
| `cap` | bắt buộc | Số request đồng thời, từ 1 |
| `rps` | không giới hạn | Số request bắt đầu mỗi giây, cho phép số lẻ như `0.5` |
| `limit` | – | Tên một mục trong `limits` |
| `tls_skip_verify` | `false` | Bỏ kiểm tra chứng chỉ khi `to` là `https://` dùng chứng chỉ tự ký |
| `host` | giữ của client | Ghi đè header `Host`, dùng khi service local phân biệt theo domain |
| `health` | thử mở TCP | Đường dẫn, hoặc object như ví dụ `image` |

### `health`

| Khóa | Mặc định | Nghĩa |
|---|---|---|
| `path` | – | Đường dẫn `GET` trên service local, không kèm phần đường dẫn trong `routes`. Mã 2xx là đạt. Không có thì chỉ thử mở TCP |
| `interval` | `10s` | Khoảng cách giữa các lần kiểm tra |
| `timeout` | `3s` | Thời gian chờ mỗi lần |
| `fails` | `3` | Số lần lỗi liên tiếp thì rút service |

- Đạt một lần là service nhận việc lại.
- Health check **quá thời gian chờ trong lúc service đang chạy đủ cap** thì không tính là lỗi. Service bận hết worker thường trả lời chậm, rút nó ra lúc này sẽ dồn tải sang máy khác.
- Kết nối bị từ chối hoặc mã ngoài 2xx luôn tính là lỗi.

### Chọn `cap` bao nhiêu

- Bắt đầu bằng số worker thật của service, ví dụ `OCTANE_WORKERS`.
- Service dùng GPU: thường từ 1 đến vài request. Đo VRAM rồi tăng dần.
- Tăng cap mà tổng request/giây không tăng, chỉ thời gian xử lý dài ra, là đã vượt mức hợp lý.

### Tham gia bằng một lệnh

Không cần tự viết `agent.yaml`. Ở máy gateway:

```bash
portpool gen worker1 --service tts --to localhost:8000 --cap 10
```

Lệnh này đăng ký agent `worker1` và in ra đúng một lệnh để dán vào máy worker:

```bash
portpool join ppj_eyJ2Ijox... --service tts --to localhost:8000 --cap 10 --install
```

`join` đổi mã lấy token, ghi `agent.yaml` và `agent.token` rồi cài agent thành [service systemd](#cài-thành-service-systemd). Bỏ `--install` thì agent chạy ngay tại terminal. Gateway nhận agent ngay, không cần sửa file hay nạp lại.

- Mã dùng một lần, hết hạn sau 1 giờ (đổi bằng `--expires`). Lộ mã sau khi dùng không gây hại.
- Bỏ `--to`, `--cap` khi `gen` thì lệnh in ra có chỗ trống `PORT`, `CAP` để người chạy worker tự điền.
- Chạy lại `join` khi máy đã tham gia: bỏ qua mã, dùng cấu hình sẵn có. Nhờ vậy đặt được trong container tự khởi động lại. Muốn tham gia lại từ đầu thì thêm `--force`.
- Thêm service thứ hai: sửa `agent.yaml` rồi nạp lại. Ở gateway cần cho phép trước bằng `--allow tts,whisper` khi `gen`.
- Vị trí mặc định: `/etc/portpool/` nếu chạy bằng root, còn lại là `~/.config/portpool/`. Đổi bằng `-c` (không dùng được cùng `--install`). Các lần sau chỉ cần `portpool agent`.

### Cài thành service systemd

`portpool join ... --install`, hoặc `portpool service install` nếu đã có sẵn `/etc/portpool/agent.yaml`. Cần root và Linux có systemd. Máy không đủ điều kiện thì lệnh dừng trước khi dùng mã tham gia.

Lệnh này:

- Chép chương trình vào `/usr/local/bin/portpool`.
- Tạo tài khoản hệ thống `portpool` để chạy agent, không chạy bằng root. `agent.yaml` và `agent.token` chỉ root và tài khoản này đọc được.
- Tạo service `portpool-agent`: chạy cùng máy, tự chạy lại sau 3 giây nếu tiến trình chết.
- Chờ agent nối được gateway rồi mới báo xong.

| Việc | Lệnh |
|---|---|
| Xem trạng thái, gồm cả đã nối gateway hay chưa | `systemctl status portpool-agent` |
| Xem log | `journalctl -u portpool-agent -f` |
| Nạp lại sau khi sửa `agent.yaml` | `systemctl reload portpool-agent` |
| Sửa thiết lập của service | `systemctl edit portpool-agent` |
| Nâng cấp | Cài bản mới rồi `portpool service install` |
| Gỡ, giữ cấu hình | `portpool service uninstall` |
| Gỡ, xóa cả cấu hình và token | `portpool service uninstall --purge` |

Service dừng tối đa `shutdown_timeout` + 10 giây, tính lúc cài. Tăng `shutdown_timeout` thì chạy lại `portpool service install`.

Windows và macOS chưa có `--install`, hãy chạy `portpool agent` bằng công cụ quản lý tiến trình của máy.

## 3. `gateway.yaml`

```yaml
listen:
  public: 127.0.0.1:8080
  agent: 127.0.0.1:8081
  admin: 127.0.0.1:9090

agent_url: wss://gw.example.com/connect
agents_file: agents.yaml

trusted_proxies: [127.0.0.1/32]

heartbeat: { interval: 5s, timeout: 15s }

defaults:
  queue: { max: 100, timeout: 20s, no_worker_timeout: 3s }
  timeouts: { first_byte: 75s, idle: 60s }
  max_body: 10MB

services:
  tts:
    routes:
      - tts.example.com        # cả domain
      - api.example.com/tts    # một phần của domain dùng chung
    retry: true

  whisper:
    routes: [api.example.com/whisper]
    queue: { max: 20, timeout: 60s }
    max_body: 200MB

  image:
    routes: [api.example.com/image]
    queue: { max: 20, timeout: 60s }
```

### Cấp ngoài cùng

| Khóa | Mặc định | Nghĩa |
|---|---|---|
| `listen.public` | `127.0.0.1:8080` | Nhận request từ client |
| `listen.agent` | `127.0.0.1:8081` | Nhận kết nối agent, chỉ có `/connect` và `/join` |
| `listen.admin` | `127.0.0.1:9090` | `/healthz`, `/status`, `/metrics`. **Không có xác thực**, không mở ra ngoài |
| `agent_url` | – | Địa chỉ công khai của `/connect`. Cần có để dùng `portpool gen` |
| `agents_file` | `agents.yaml` | Danh sách agent, do các lệnh quản lý. Đường dẫn tính từ thư mục của `gateway.yaml` |
| `heartbeat.interval` | `5s` | Khoảng cách giữa các lần `ping` |
| `heartbeat.timeout` | `15s` | Im lặng quá mức này thì đóng phiên, ít nhất gấp đôi `interval` |
| `trusted_proxies` | rỗng | Dải IP được tin header `X-Forwarded-*` |
| `shutdown_timeout` | `30s` | Thời gian chờ request đang chạy khi tắt |
| `log_level` | `info` | Như agent |
| `defaults` | – | Giá trị chung cho mọi service, từng service ghi đè từng khóa |

Tách cổng `public` và `agent` để có thể đặt tường lửa, domain và timeout riêng cho đường kết nối của agent.

### `services.<tên>`

| Khóa | Mặc định | Nghĩa |
|---|---|---|
| `routes` | bắt buộc | Danh sách `domain` hoặc `domain/đường-dẫn`, xem [mục dưới](#routes) |
| `strip_path` | `true` | Cắt đường dẫn đã khai trong `routes` trước khi gửi tới service |
| `queue.max` | `100` | Số request được chờ. `0` là không cho chờ |
| `queue.timeout` | `20s` | Thời gian chờ tối đa khi mọi worker bận |
| `queue.no_worker_timeout` | `3s` | Thời gian chờ khi không có worker nào sẵn sàng |
| `timeouts.first_byte` | `75s` | Thời gian chờ service bắt đầu trả lời |
| `timeouts.idle` | `60s` | Khoảng im lặng tối đa giữa response, kể cả WebSocket |
| `max_body` | `10MB` | Kích thước body tối đa |
| `retry` | `false` | Cho gửi lại khi worker chết giữa chừng. Chỉ bật khi chạy lặp không gây hại |
| `retry_body_max` | `1MB` | Body tới mức này được giữ trong RAM để có thể gửi lại. Lớn hơn thì chuyển thẳng theo kiểu streaming |

Nếu gateway nằm sau Cloudflare, nên giữ `queue.timeout + timeouts.first_byte` dưới giới hạn chờ của Cloudflare (khoảng 100 giây, cần kiểm tra theo gói đang dùng). Mặc định ở trên có tổng xấu nhất là 95 giây. Nếu tăng một trong hai (như `whisper` trong ví dụ), service phải stream sớm hoặc dùng domain không đi qua Cloudflare.

### `routes`

Nhiều service có thể dùng chung một domain, và một service có thể có nhiều route.

| Viết | Khớp với |
|---|---|
| `tts.example.com` | Mọi đường dẫn của domain |
| `api.example.com/tts` | `/tts` và mọi thứ dưới `/tts/`, **không** khớp `/ttsx` |
| `api.example.com/tts/v2` | Như trên, và được ưu tiên hơn `/tts` vì dài hơn |

- Domain phải đầy đủ, không wildcard, không kèm port hay `https://`.
- Đường dẫn phân biệt hoa thường, không có `/` ở cuối, không chứa `?`, `%`, `.` hoặc `..` đứng riêng một đoạn.
- Mỗi cặp domain và đường dẫn chỉ thuộc một service. Thứ tự khai báo không ảnh hưởng, đường dẫn dài hơn luôn thắng.
- Khai báo riêng `api.example.com` cho một service thì service đó nhận mọi đường dẫn không khớp route nào khác. Không khai báo thì trả `404`.

**`strip_path`** với route `api.example.com/tts`:

| Client gọi | `strip_path: true` | `strip_path: false` |
|---|---|---|
| `/tts/api/tts?voice=a` | `/api/tts?voice=a` | `/tts/api/tts?voice=a` |
| `/tts` | `/` | `/tts` |

Mặc định cắt, vì service ở port local thường không biết mình đang nằm dưới đường dẫn nào. Nên đặt `false` khi service đã tự phục vụ đúng đường dẫn đó.

Khi nào nên dùng domain riêng thay cho đường dẫn:

- **Service có giao diện web.** Gateway không sửa HTML, `Location` hay cookie, nên link dạng `/assets/app.js` và chuyển hướng tới `/login` sẽ mất phần `/tts`. Gateway có gửi `X-Forwarded-Prefix`, nhưng service phải tự hỗ trợ header này.
- **Service kiểm tra chữ ký của URL.** Chữ ký tính trên đường dẫn gốc sẽ sai sau khi cắt.
- **Các service không tin nhau.** Chung domain là chung cookie và quyền truy cập của trình duyệt.

API thuần dùng token trong header thường không gặp các vấn đề này.

### `agents.yaml`

File này do các lệnh quản lý, bình thường không cần sửa tay:

```yaml
agents:
  worker1:
    allow: [tts, whisper, image]
    token_hash: sha256:0000000000000000000000000000000000000000000000000000000000000000
```

| Lệnh | Việc |
|---|---|
| `portpool gen <tên> --service <service>` | Thêm agent và in lệnh `join`. Agent đã có thì cấp mã mới kèm `--force`, dùng để đổi token |
| `portpool revoke <tên>` | Xóa agent, phiên đang kết nối bị ngắt |
| `portpool status` | Xem agent đang nối, tải và hàng đợi |

- `--allow` là danh sách service agent được đăng ký, mặc định chỉ gồm `--service`. Phải ghi rõ từng tên, không có `*`.
- Chỉ lưu hash của token và của mã, không lưu bản gốc.
- Khi chạy bằng Docker, mount **cả thư mục** config chứ không mount từng file, vì lệnh thay file bằng cách đổi tên. Chạy lệnh bằng `docker compose exec gateway portpool ...`.

## 4. Nạp lại config

Gửi `SIGHUP` cho tiến trình. File mới có lỗi thì giữ config đang chạy và ghi log lỗi.

| Cách chạy | Lệnh |
|---|---|
| Agent bằng systemd | `systemctl reload portpool-agent` |
| Gateway bằng compose | `docker compose exec gateway kill -HUP 1` |

**Không dùng `docker kill -s HUP`.** Docker coi đó là người dùng chủ động dừng, nên sau đó nếu gateway chết thì `restart: unless-stopped` không tự chạy lại nữa.

| Thay đổi | Cách áp dụng |
|---|---|
| Agent: `services`, `limits` | Nạp lại, không ngắt request đang chạy |
| Gateway: `services`, `defaults`, `trusted_proxies` | Nạp lại, không ngắt request đang chạy |
| `agents.yaml` | **Tự nhận trong 2 giây**, không cần `SIGHUP`. Agent bị thu hồi thì ngắt ngay |
| `gateway`, `token`, `listen.*`, `heartbeat`, `agents_file` | Phải khởi động lại |

Trên Windows không có `SIGHUP`, phải khởi động lại agent.

## 5. Kiểm tra config

```bash
portpool check -c agent.yaml
```

Lệnh tự nhận loại file qua khóa `gateway` (chỉ có ở `agent.yaml`). Các lỗi phải bắt được:

- Khóa lạ, thiếu khóa bắt buộc, sai đơn vị, thiếu biến môi trường.
- `limit` trỏ tới tên không có trong `limits`.
- `to` có đường dẫn, hoặc sai giao thức.
- Hai service trùng cả domain lẫn đường dẫn, hoặc `routes` sai định dạng.
- `allow` chứa service chưa khai báo.

Cảnh báo, không chặn chạy: `cap` lớn hơn `limit` của nó, và `listen.admin` không phải loopback.

## 6. nginx phía trước gateway

```nginx
# Client
server {
    listen 443 ssl;
    server_name api.example.com tts.example.com;

    client_max_body_size 200m;     # bằng max_body lớn nhất trong các service của domain

    location / {
        proxy_pass http://127.0.0.1:8080;   # không thêm / ở cuối, để giữ nguyên đường dẫn
        proxy_http_version 1.1;
        proxy_set_header Host $host;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_set_header X-Forwarded-Proto $scheme;
        proxy_buffering off;
        proxy_request_buffering off;
        proxy_read_timeout 150s;   # lớn hơn queue.timeout + timeouts.first_byte lớn nhất
    }
}

# Agent
server {
    listen 443 ssl;
    server_name gw.example.com;

    location ~ ^/(connect|join)$ {
        proxy_pass http://127.0.0.1:8081;
        proxy_http_version 1.1;
        proxy_set_header Host $host;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;   # để status hiện IP thật của agent
        proxy_set_header Upgrade $http_upgrade;
        proxy_set_header Connection "upgrade";
        proxy_read_timeout 120s;   # lớn hơn heartbeat.timeout
        proxy_send_timeout 120s;
        proxy_buffering off;
    }
}
```

nginx chỉ cần một `location /` cho mọi service, việc chia đường dẫn do gateway làm. Thêm service mới trên domain có sẵn thì không phải sửa nginx, trừ khi cần giới hạn lớn hơn.

Hai server trên chưa kèm khai báo chứng chỉ. Service dùng WebSocket thì server của client cũng cần hai dòng `Upgrade` và `Connection`.

Domain của agent nên trỏ thẳng, không qua proxy của Cloudflare, để tránh thêm một chặng và tránh bị ngắt kết nối dài.
