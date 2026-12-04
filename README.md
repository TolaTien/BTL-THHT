# Chủ đề 06 – So sánh Tích hợp Đồng bộ (REST API) và Bất đồng bộ (RabbitMQ Middleware)

Bài tập lớn học phần **Nhập môn Tích hợp Hệ thống (PTIT)** — Xây dựng hai phương án tích hợp cho cùng một nghiệp vụ **tạo khoản học phí** từ **Academic Service** sang **Finance Service**, kèm kiểm thử độ tin cậy, xử lý lỗi và đo đạc thực nghiệm.

---

## 1. Điểm nổi bật của hệ thống

- **Đáp ứng 100% yêu cầu R1–R7 & bộ kiểm thử TC01–TC08:**
  - Tách biệt **2 hệ thống độc lập** (`Academic Service` & `Finance Service`) và **2 database logic + 2 user MySQL riêng** (`academic_db`/`academic_user` và `finance_db`/`finance_user`).
  - Tách riêng **`finance-api`** và **`finance-consumer`** thành 2 container độc lập để demo chính xác kịch bản dừng REST API (TC02) và dừng/bật Consumer (TC04–TC05).
  - Cấu hình đầy đủ độ tin cậy RabbitMQ: **Durable Exchange**, **Durable Queue**, **Persistent Message (`delivery_mode=2`)**, **Publisher Confirms**, **Manual ACK sau DB commit**.
  - **Idempotency trong Transaction:** khóa `UNIQUE(event_id)` trên `tuition_bills` và `processed_events` đảm bảo không tạo hóa đơn trùng khi gửi lại (TC06) hoặc redeliver (TC08).
- **Tính năng mở rộng nâng cao:**
  - **Dead Letter Queue (`tuition.dlx` → `tuition.dlq`) & Retry có giới hạn:** xử lý an toàn message lỗi dữ liệu (TC07) mà không gây vòng lặp requeue vô hạn.
  - **Mô phỏng crash thật trước ACK (TC08):** Consumer commit DB rồi đóng channel không ACK để chứng minh thực tế cơ chế _at-least-once delivery + idempotent consumer_.
  - **Benchmark tự động (20–30 request/phương án):** đo `min / avg / p95 / max` cho `REST response time`, `RabbitMQ publish confirm`, `Consumer processing time` và `End-to-End time`.
  - **Live Demo & Observability Dashboard** (`http://localhost:8000/dashboard`, chạy hoàn toàn offline).

---

## 2. Cấu trúc dự án & Phân công 3 thành viên

```text
BTL-THHT/
├── academic-service/          # [Thành viên 1] FastAPI, academic_db, REST Client, RabbitMQ Producer, Dashboard
├── finance-service/           # [Thành viên 2] FastAPI REST API, finance_db, RabbitMQ Consumer (ACK/DLQ/Idempotency)
├── database/
│   └── init.sql               # Khởi tạo academic_db, finance_db, dữ liệu mẫu & phân quyền tách biệt
├── tests/
│   ├── common.py
│   ├── test_sync.py           # TC01, TC02, TC07-REST
│   ├── test_async.py          # TC03, TC04, TC05, TC07-ASYNC, TC08
│   ├── test_duplicate.py      # TC06 (Duplicate xuyên suốt RabbitMQ & REST)
│   └── run_all_tests.py       # Chạy toàn bộ TC01-TC08 + Benchmark & xuất báo cáo CSV/MD
├── postman/
│   └── integration_collection.json
├── docs/
│   ├── API_CONTRACT.md        # Hợp đồng API & Message Schema
│   ├── ARCHITECTURE.md        # Sơ đồ kiến trúc & Sequence Diagram (Mermaid)
│   ├── DEMO_SCRIPT.md         # Kịch bản thuyết trình demo 10 phút
│   ├── images/                # 10 ảnh minh chứng thật (Dashboard, Swagger, RabbitMQ UI, TC02/04, Benchmark)
│   ├── test-results/          # Kết quả thực nghiệm tự động (TEST_REPORT.md, CSV, JSON)
│   ├── Bao_Cao_Chi_Tiet.docx                              # Báo cáo Word 57 trang kèm ảnh minh chứng
│   └── Slide_Bao_ve_Chu_de_06.pptx                        # Slide thuyết trình bảo vệ 12 trang (16:9)
├── docker-compose.yml         # [Thành viên 3] 5 container: mysql, rabbitmq, finance-api, finance-consumer, academic-service
├── .env.example
└── README.md
```

---

## 3. Hướng dẫn cài đặt và khởi chạy nhanh

### Yêu cầu môi trường

- **Docker Desktop** (đã bao gồm `docker compose`)
- **Python 3.10+** (chỉ cần nếu muốn chạy script kiểm thử tự động `tests/run_all_tests.py`)
- **Postman** (tùy chọn, có thể import `postman/integration_collection.json`)

### Bước 1: Tạo file biến môi trường

```bash
cp .env.example .env
```

_(Trên Windows PowerShell: `Copy-Item .env.example .env`.)_

> **Lưu ý về `.env`:** `.env.example` đã điền sẵn giá trị demo, giữ nguyên là chạy được, không cần chỉnh sửa. Tài khoản và database ứng dụng được tạo cố định trong `database/init.sql`; nếu đổi credential, cần cập nhật URL tương ứng trong `.env` và `init.sql`. File `init.sql` chỉ chạy khi tạo volume MySQL mới. `docker compose down -v` sẽ xóa dữ liệu MySQL và RabbitMQ hiện có.

### Bước 2: Khởi động toàn bộ hệ thống bằng 1 lệnh

```bash
docker compose up --build -d
```

### Bước 3: Kiểm tra các giao diện & endpoint

| Dịch vụ                    | URL                               | Thông tin                               |
| -------------------------- | --------------------------------- | --------------------------------------- |
| **Live Demo Dashboard**    | `http://localhost:8000/dashboard` | Bảng điều khiển trực quan toàn hệ thống |
| **Academic Swagger UI**    | `http://localhost:8000/docs`      | API của Academic Service                |
| **Finance Swagger UI**     | `http://localhost:8001/docs`      | API của Finance Service                 |
| **RabbitMQ Management UI** | `http://localhost:15672`          | User: `admin` / Pass: `admin123`        |
| **MySQL (Host Port)**      | `localhost:3307`                  | DB: `academic_db`, `finance_db`         |

---

## 4. Chạy kiểm thử

### Cách 1: Chạy tự động toàn bộ TC01 – TC08 + Benchmark 20 requests

```bash
python tests/run_all_tests.py
```

Script sẽ tự động chạy đủ 8 kịch bản (bao gồm dừng/bật `finance-api` và `finance-consumer`), kiểm chứng RabbitMQ Queue + MySQL và xuất kết quả vào `docs/test-results/TEST_REPORT.md` và `docs/test-results/experiment_results.csv`.

### Cách 2: Thao tác tắt/bật service thủ công khi Demo

```bash
# TC02: Tắt Finance REST API để kiểm chứng REST thất bại
docker compose stop finance-api
docker compose start finance-api

# TC04 - TC05: Tắt Finance Consumer để quan sát message chờ trong Queue, rồi bật lại
docker compose stop finance-consumer
docker compose start finance-consumer

# Xem log realtime của Consumer (rất hữu ích khi demo TC08)
docker compose logs -f finance-consumer
```

### Truy vấn kiểm chứng Database trực tiếp (khi giảng viên yêu cầu)

```bash
# Xem log phía Academic
docker exec -it si-mysql mysql -uacademic_user -pacademic_pass_demo academic_db -e "SELECT event_id, integration_mode, send_status, duration_ms, sent_at FROM outgoing_events ORDER BY id DESC LIMIT 10;"

# Xem hóa đơn & chống trùng phía Finance
docker exec -it si-mysql mysql -ufinance_user -pfinance_pass_demo finance_db -e "SELECT bill_id, event_id, student_id, amount, source_mode, processing_ms FROM tuition_bills ORDER BY bill_id DESC LIMIT 10;"
docker exec -it si-mysql mysql -ufinance_user -pfinance_pass_demo finance_db -e "SELECT event_id, source_mode, result, duplicate_hits FROM processed_events ORDER BY processed_at DESC LIMIT 10;"
```

### Dừng & dọn dẹp hệ thống

```bash
docker compose down          # Dừng container, giữ lại dữ liệu volume
docker compose down -v       # Dừng container và xóa sạch volume DB/RabbitMQ
```
