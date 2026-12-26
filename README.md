# Mộc Studio — demo RabbitMQ và Kafka

Đặt hàng → tạo hóa đơn PDF → gửi email kèm PDF. Consumer chạy bằng process thật; xem queue, ACK, giao lại, DLQ và Kafka partition trên giao diện.

## Video demo

- [Video hướng dẫn & demo (SOA - Google Drive)](https://drive.google.com/drive/folders/1HYGq1YvN2_L4j3rLZGECZlW-Dq4e538k)

## Chỉ cần Git và Docker

Cài Git và Docker Desktop, mở Docker và đợi Engine chạy. Windows dùng Linux containers/WSL 2; Linux dùng Docker Engine kèm Compose v2. Không cần Python, Node, tài khoản email hoặc `.env` để chạy mặc định.

```powershell
git clone --depth 1 https://github.com/Sunn-dk/demo_soa_rabbitmq.git
cd demo_soa_rabbitmq
docker compose --profile kafka up -d --build --wait --wait-timeout 240
```

Windows có thể bấm **start-demo.cmd** sau khi clone. Lần đầu cần Internet để tải image/thư viện. Cổng đang được ứng dụng khác dùng thì đổi trong `.env.example`, lưu thành `.env`; file này không đưa lên GitHub.

| Mở trang | Dùng để |
|---|---|
| http://localhost:8000 | Cửa hàng, đơn hàng, vận hành và so sánh Kafka |
| http://localhost:8025 | Xem email SMTP và PDF trong Mailpit |
| http://localhost:15672 | RabbitMQ Management: `guest` / `guest` |
| http://localhost:8000/docs | Thử API |

**Bắt đầu với 0 worker:** đặt một đơn, vào Phòng vận hành, thêm consumer **Tạo hóa đơn PDF**, sau đó thêm consumer **Gửi email kèm PDF**. Mở Mailpit xem thư và file đính kèm. Chọn nhịp quan sát 4s để nhìn rõ, 0s để bỏ giãn thời gian. Tab RabbitMQ & Kafka có nút chuẩn bị consumer, nạp cùng lô đơn, lỗi email và replay.

## Chỉ cần đọc ba tài liệu

1. [Lời thoại và kịch bản demo 15–20 phút](docs/DEMO_CUA_HANG.md): bấm gì, quan sát gì, nói gì.
2. [Giải thích code](docs/SO_TAY_DOC_CODE.md): chức năng, vì sao dùng, bỏ/thay thì sao, câu hỏi GV; đã gộp so sánh Kafka và nguồn học chính thức.
3. [Cấu trúc file và sơ đồ điều khiển](docs/LUONG_XU_LY.md): từ nút bấm qua API, DB, broker, worker đến PDF/email.

[Bản PDF tổng hợp để in](docs/Huong_Dan_Demo_Cua_Hang_RabbitMQ.pdf) chứa lời thoại, sơ đồ, giải thích code và trích đoạn có số dòng. [Kiểm thử và kết quả](tests/README.md) dành cho kiểm tra kỹ thuật, không cần chạy để mở demo. `tools/build_guide.py` tái tạo PDF nếu có môi trường Python kèm requirements.

## File chạy chính

Nếu sửa code bằng IDE trên máy, có thể dùng `.venv` ngay trong dự án để IDE tìm đủ thư viện. Môi trường này chỉ dùng cục bộ và không đưa lên GitHub; chạy Docker vẫn không cần nó:

```powershell
py -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

Trong IDE chọn interpreter `.venv/Scripts/python.exe`. Chạy demo bằng `start-demo.cmd` hoặc lệnh Docker ở trên; không cần kích hoạt `.venv` cho Docker.

```text
app.py                Mở FastAPI và gắn giao diện/API
shop/api.py           Nhận HTTP, outbox dispatcher, điều khiển worker
shop/store.py         Giá server, SQLite, transaction và chống trùng
shop/broker.py        Kết nối, routing, publish RabbitMQ/Kafka
shop/worker.py        Consumer, ACK/NACK, offset và phục hồi
shop/fulfillment.py   Tạo PDF và gửi SMTP
static/               HTML/JS/CSS, đủ 6 ảnh shop, font tiếng Việt
docs/                 Ba tài liệu trình bày và PDF tổng hợp
tests/                Kiểm thử; không phải phần người mua hàng sử dụng
tools/                Công cụ tạo PDF tài liệu
```

Ảnh và font được đóng cùng source, không tải ảnh ngoài khi xem shop. Code và tài liệu khoảng 5 MB; Docker cần thêm dung lượng cho bốn image. Giữ giấy phép font ở `static/fonts/LICENSE-DejaVu.txt`.

## Dừng, cập nhật và giữ dữ liệu

```powershell
docker compose --profile kafka down
```

Lệnh này giữ DB/PDF trong `data/` và các Docker volumes. Không dùng `down -v` khi cần giữ dữ liệu. Khi cập nhật code, chạy `git pull --ff-only` rồi chạy lại lệnh `up --build` ở trên. Web khởi động lại không tự mở consumer; thêm consumer để xử lý backlog.

Reset trên web cần dừng hết worker trước; xóa dữ liệu phiên cửa hàng và purge queue tương ứng, giữ PDF cũ/thư Mailpit, đổi topic generation Kafka. Không reset chỉ để kiểm tra khởi chạy.

## Khi chưa có kết quả

- Chưa có PDF: kiểm tra consumer hóa đơn, outbox và Ready.
- Có PDF nhưng chưa có thư: thêm consumer email, kiểm tra Mailpit và DLQ.
- Kafka chưa kết nối: bật `--profile kafka`, đợi healthy và rebalance. Bốn consumer trên hai partition sẽ có hai consumer không được giao partition.
- Lỗi khởi chạy: `docker compose ps` và `docker compose logs --tail 40 web rabbitmq kafka mailpit`.

Demo dùng một broker mỗi hệ, SQLite/file local và SMTP Mailpit, chỉ bind cổng trên 127.0.0.1. HTTP 202 nghĩa là đơn + outbox đã commit; chưa hứa PDF/email hoàn tất. SQLite, broker và SMTP không chung transaction nên email vẫn có khoảng lỗi có thể gửi lặp. Không dùng demo này làm benchmark, hệ thống thanh toán hoặc cấu hình production. Xem sổ tay để hiểu đúng phạm vi ACK, DLQ, Kafka classic groups, Share Groups và RabbitMQ Streams.
