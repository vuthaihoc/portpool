# portpool

Biến một port HTTP trên máy bất kỳ thành worker của một dịch vụ public, không cần IP public hay mở port.

> Trạng thái: MVP chạy được, chưa dùng cho production. `portpool` là tên tạm.

```
Client → nginx (TLS) → portpool gateway ⇐ wss ⇐ portpool agent → localhost:8000
                                        ⇐ wss ⇐ portpool agent → localhost:9000
```

Agent tự kết nối ra gateway, khai báo các service và số request đồng thời (cap) chịu được. Gateway giao việc cho agent đang nhẹ tải nhất, và cho request xếp hàng khi tất cả đều bận.

## Cài đặt

Linux hoặc macOS:

```bash
curl -fsSL https://vuthaihoc.github.io/portpool/install.sh | sh
```

Script tải bản mới nhất từ [Releases](https://github.com/vuthaihoc/portpool/releases), kiểm tra SHA-256 rồi đặt vào `/usr/local/bin`. Đổi bằng biến `PORTPOOL_VERSION` (ví dụ `v0.1.0`) và `PORTPOOL_DIR`. Windows: tải file `.exe` ở trang Releases.

## Dùng thử

**1. Máy gateway:** sửa [examples/gateway.yaml](examples/gateway.yaml) theo domain của bạn, đặt nginx phía trước theo [docs/config.md](docs/config.md#6-nginx-phía-trước-gateway), rồi chạy:

```bash
portpool gateway -c gateway.yaml
```

Hoặc chạy bằng Docker: đặt `gateway.yaml` vào thư mục `config/` cạnh [compose.yml](compose.yml), rồi:

```bash
docker compose up -d --build
```

**2. Thêm worker:** ở máy gateway chạy lệnh dưới (với Docker thì thêm `docker compose exec gateway` ở đầu).

```bash
portpool gen worker1 -c gateway.yaml --service tts --to localhost:8000 --cap 10
```

Dán dòng `portpool join ...` nó in ra vào máy worker. Dòng này cài agent thành service systemd, tự chạy cùng máy. Máy worker chưa có portpool thì vừa cài vừa tham gia bằng một lệnh:

```bash
curl -fsSL https://vuthaihoc.github.io/portpool/install.sh | sh -s -- join ppj_... --service tts --to localhost:8000 --cap 10 --install
```

**3. Xem tình trạng:**

```bash
portpool status -c gateway.yaml
```

## Build từ mã nguồn

Chỉ cần Docker, không cần cài Go:

```bash
mkdir -p dist && docker run --rm -u "$(id -u):$(id -g)" -v "$PWD":/src -w /src -e HOME=/tmp -e CGO_ENABLED=0 golang:1 go build -buildvcs=false -o dist/portpool .
```

## Test

```bash
docker run --rm -v "$PWD":/src -w /src golang:1 go test -buildvcs=false -race ./...
```

[test/systemd.sh](test/systemd.sh) thử cài, tự chạy lại và gỡ service. Chỉ chạy trên máy dùng một lần, CI đã chạy sẵn.

## Tài liệu

- [docs/protocol.md](docs/protocol.md): giao thức giữa gateway và agent
- [docs/config.md](docs/config.md): `gateway.yaml`, `agent.yaml`, nạp lại config, nginx

## Phạm vi v1

**Có:** service HTTP/1.1 (kể cả streaming, SSE, WebSocket), nhiều service trên một agent, cap, rps, limit chung, nhiều service chung một domain theo đường dẫn, health check, heartbeat, tham gia bằng một lệnh, cài agent thành service systemd, hàng đợi, gửi lại, nạp lại config, metrics.

**Chưa có:** TCP thuần, sửa link hay cookie trong response, wildcard domain, nhiều gateway, giữ client ở cố định một worker, giới hạn request theo client, chọn worker theo nhãn, trang quản trị, cài service trên Windows và macOS.

Service phía sau nên không lưu trạng thái cục bộ. Service giữ session hoặc ghi dữ liệu riêng trên từng máy sẽ cho kết quả sai khi có nhiều worker.

## Các quyết định chính

| # | Quyết định | Đổi lại |
|---|---|---|
| 1 | Cap là **số request đồng thời**, `rps` chỉ là giới hạn phụ | Người khai báo phải biết service chịu được bao nhiêu request cùng lúc |
| 2 | Biết worker còn sống bằng **heartbeat**, gửi request ngay không chờ xác nhận | Worker chết đột ngột thì trong vài giây đầu có thể vẫn bị giao việc |
| 3 | Agent **chỉ chuyển byte**. Gateway tự thêm các header proxy chuẩn | Không sửa được nội dung ở phía agent |
| 4 | Gateway có lệnh **`gen`**, worker tham gia bằng **một lệnh** `join`. Mỗi máy một token | Mã chỉ dùng một lần, mỗi máy phải `gen` riêng |
| 5 | Mặc định **không gửi lại** khi worker chết giữa chừng, bật riêng bằng `retry: true` | Client có thể thấy lỗi 502, nhưng không bị xử lý trùng |
| 6 | Chia service **theo domain và đường dẫn**, mặc định cắt đường dẫn trước khi gửi tới service | Hợp với API. Service có giao diện web vẫn nên có domain riêng |
| 7 | **Một gateway**, trạng thái nằm trong RAM | Gateway khởi động lại thì gián đoạn vài giây |
