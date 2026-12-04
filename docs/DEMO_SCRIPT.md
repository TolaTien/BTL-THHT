# Kịch bản Demo 10 Phút & Phân vai Thuyết trình (Mục 10)

## Chuẩn bị trước giờ bảo vệ (2 phút)
1. Mở terminal tại thư mục `BTL-THHT`, khởi động sạch hệ thống:
   ```powershell
   docker compose up -d
   ```
2. Mở sẵn 3 tab trình duyệt:
   - Tab 1: **Live Demo Dashboard**: `http://localhost:8000/dashboard`
   - Tab 2: **RabbitMQ Management UI**: `http://localhost:15672` (`admin` / `admin123`) → chọn sẵn tab **Queues and Streams**
   - Tab 3: **Swagger UI**: `http://localhost:8000/docs` và `http://localhost:8001/docs`
3. Bấm nút **Reset dữ liệu Demo** trên Dashboard để bảng trống sạch trước khi bắt đầu.

---

## Tiến trình Demo (10 phút)

### Phút 0–1 | Thành viên 1 (Academic): Giới thiệu bài toán & kiến trúc
- Trình bày 2 hệ thống độc lập (`Academic` cổng `8000` dùng `academic_db`, `Finance` cổng `8001` dùng `finance_db`, có 2 user MySQL riêng không truy cập chéo DB).
- Nêu mục tiêu so sánh 2 cách truyền cùng 1 yêu cầu tạo khoản học phí (`SV001`, `2026-1`, `5.000.000 VND`): REST đồng bộ vs RabbitMQ bất đồng bộ.

### Phút 1–3 | Thành viên 1 + Thành viên 2: Demo REST API Đồng bộ (TC01 & TC02)
1. **TC01 (Finance bình thường):** Trên Dashboard bấm **Gửi REST Đồng bộ** → chỉ ra HTTP `201`, `response_time = response_at - sent_at`, hóa đơn xuất hiện ngay ở bảng `finance_db.tuition_bills`.
2. **TC02 (Finance API tạm ngừng):** Chạy lệnh:
   ```powershell
   docker compose stop finance-api
   ```
   - Dashboard chuyển badge `Finance REST API` sang màu đỏ **DOWN**.
   - Bấm **Gửi REST Đồng bộ** → nhận HTTP `503`, `academic_db.outgoing_events` ghi rõ `FAILED`, **không báo tạo hóa đơn giả**.
   - Bật lại: `docker compose start finance-api`.

### Phút 3–5 | Thành viên 3 + Thành viên 2: Demo RabbitMQ Bất đồng bộ (TC03)
- Bấm **Gửi RabbitMQ Bất đồng bộ** → Academic nhận ngay HTTP `202 Accepted` kèm `broker_confirmed_at` (**Publisher Confirm**).
- Nhấn mạnh: *Publisher Confirm chỉ xác nhận RabbitMQ broker đã nhận message, chưa đồng nghĩa Finance đã tạo hóa đơn.*
- Mở RabbitMQ UI chỉ rõ cờ **D** (Durable Queue), message `delivery_mode=2`, và xem bảng `finance_db.tuition_bills` thấy hóa đơn đã được Consumer xử lý (`source_mode=RABBITMQ`) và ACK.

### Phút 5–7 | Thành viên 3: Dừng & Bật lại Finance Consumer (TC04 & TC05)
1. Chạy lệnh:
   ```powershell
   docker compose stop finance-consumer
   ```
2. Bấm **Gửi RabbitMQ Bất đồng bộ** (gửi 1–2 lần) → Academic vẫn nhận HTTP `202` (`PUBLISHED`).
3. Chỉ sang RabbitMQ UI / Dashboard: `Consumers = 0`, `Ready` tăng lên, bảng `finance_db.tuition_bills` chưa có hóa đơn mới.
4. Bật lại Consumer:
   ```powershell
   docker compose start finance-consumer
   ```
5. Quan sát trong 2 giây: `Queue Ready` về `0`, toàn bộ hóa đơn chờ được ghi vào `finance_db` và ACK sạch sẽ.

### Phút 7–8.5 | Thành viên 2: Idempotency, DLQ & Redelivery (TC06, TC07, TC08)
1. **TC06 (Duplicate):** Bấm **TC06: Gửi trùng event_id gần nhất** → bảng `finance_db` vẫn chỉ có **1 hóa đơn**, cột `Dup hits` tăng lên `1`.
2. **TC07 (Invalid → DLQ):** Bấm **TC07: Gửi dữ liệu sai** (`amount=-500`) → Consumer validate thất bại, không requeue vô hạn mà `NACK(requeue=False)` đẩy thẳng sang `tuition.dlq` + ghi vào `dead_letter_logs`.
3. **TC08 (Crash trước ACK):** Bấm **TC08: Crash trước ACK** → mở log `docker compose logs --tail=20 finance-consumer` cho giảng viên thấy rõ: Consumer commit DB → giả lập crash không ACK → RabbitMQ redeliver (`redelivered=True`) → Idempotency chặn tạo hóa đơn trùng → ACK an toàn.

### Phút 8.5–10 | Cả nhóm / Thành viên 3: Benchmark & Kết luận
- Bấm **Chạy Benchmark (20 Sync + 20 Async)** hoặc mở sẵn `docs/test-results/TEST_REPORT.md` để trình bày bảng so sánh thực nghiệm.
- **Kết luận chuẩn (Mục 10.1):** Không khẳng định bất đồng bộ luôn tốt hơn; chọn REST khi cần kết quả nghiệp vụ ngay và dịch vụ đích sẵn sàng cao; chọn RabbitMQ khi cần tách thời điểm gửi/xử lý và chịu gián đoạn ngắn của Consumer (đánh đổi bằng vận hành broker, ACK, duplicate, DLQ và độ trễ nhất quán cuối cùng).
