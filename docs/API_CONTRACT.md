# Hợp đồng Tích hợp (API Contract & Message Schema)

Tài liệu thống nhất hợp đồng dữ liệu giữa **Thành viên 1 (Academic Service)**, **Thành viên 2 (Finance Service)** và **Thành viên 3 (RabbitMQ / Docker / Testing)**.

---

## 1. JSON Schema dùng chung (REST API & RabbitMQ)

Cả hai phương án đồng bộ và bất đồng bộ xử lý **cùng một cấu trúc sự kiện** để phép so sánh có ý nghĩa:

```json
{
  "event_id": "EVT-001",
  "event_type": "tuition.created",
  "student_id": "SV001",
  "semester": "2026-1",
  "amount": 5000000,
  "currency": "VND",
  "created_at": "2026-11-29T10:00:00.000+07:00"
}
```

| Trường | Kiểu | Bắt buộc | Quy tắc kiểm tra |
|---|---|---|---|
| `event_id` | `string` | Có | Định danh duy nhất cho yêu cầu nghiệp vụ; dùng làm khóa chống trùng (`UNIQUE`) tại Finance |
| `event_type` | `string` | Có | Giá trị cố định: `tuition.created` |
| `student_id` | `string` | Có | Không rỗng (vd: `SV001` – `SV005`) |
| `semester` | `string` | Có | Không rỗng (vd: `2026-1`) |
| `amount` | `number` | Có | Số tiền học phí, bắt buộc `> 0` |
| `currency` | `string` | Có | Mặc định `VND` |
| `created_at` | `string` | Có | ISO 8601 có múi giờ `+07:00` |

---

## 2. REST API Contract

### 2.1. Academic Service (`http://localhost:8000`)
- `GET /dashboard` — Live Demo & Observability Console (hoạt động offline)
- `GET /docs` — Swagger UI
- `GET /health` — Kiểm tra trạng thái service
- `GET /api/academic/students` — Danh sách sinh viên & đăng ký học phần giả lập
- `GET /api/academic/outgoing-events` — Lịch sử yêu cầu đã gửi kèm `sent_at`, `broker_confirmed_at`, `response_at`, `duration_ms`
- `POST /api/academic/tuition-requests/sync` — Gửi yêu cầu học phí đồng bộ sang Finance API
- `POST /api/academic/tuition-requests/async` — Publish message bất đồng bộ vào RabbitMQ
- `POST /api/academic/benchmark` — Chạy thực nghiệm N yêu cầu REST vs RabbitMQ
- `GET /api/academic/system-status` — Tổng hợp trạng thái Academic, Finance API và RabbitMQ Queue

### 2.2. Finance Service (`http://localhost:8001`, nội bộ Docker: `http://finance-api:8001`)
- `POST /api/finance/tuition-bills`
  - **201 Created:** Tạo khoản học phí mới thành công
  - **200 OK (`status: "DUPLICATE"`):** `event_id` đã được xử lý trước đó, bỏ qua không tạo hóa đơn thứ hai
  - **422 Unprocessable Entity:** Dữ liệu thiếu trường hoặc `amount <= 0` / `student_id` rỗng
- `GET /api/finance/tuition-bills` — Danh sách khoản học phí đã lưu
- `GET /api/finance/processed-events` — Bảng dấu vết idempotency (`duplicate_hits`)
- `GET /api/finance/dead-letters` — Nhật ký message lỗi đã bị NACK và chuyển sang DLQ

---

## 3. Cấu hình RabbitMQ Topology (Mục 5.4)

| Thành phần | Tên | Thuộc tính | Ý nghĩa |
|---|---|---|---|
| Main Exchange | `tuition.exchange` | `type=direct`, `durable=True` | Định tuyến sự kiện theo routing key |
| Main Queue | `tuition.created.queue` | `durable=True`, gắn `x-dead-letter-exchange=tuition.dlx` | Lưu bền vững qua restart broker |
| Routing Key | `tuition.created` | — | Khớp giữa Producer và Main Queue |
| Dead Letter Exchange | `tuition.dlx` | `type=direct`, `durable=True` | Nhận message bị NACK (`requeue=False`) |
| Dead Letter Queue | `tuition.dlq` | `durable=True`, key `tuition.dead` | Chứa message lỗi dữ liệu (TC07) hoặc quá số lần retry |
| Message Persistence | `delivery_mode=2` | `content_type=application/json` | Yêu cầu RabbitMQ lưu message bền vững xuống đĩa |
| Publisher Confirms | `confirm_delivery()` | `mandatory=True` | Xác nhận broker đã tiếp nhận publish |
| Consumer ACK | `auto_ack=False` | `prefetch_count=1`, ACK **sau** DB commit | Tránh mất message khi consumer dừng đột ngột |

---

## 4. Tách biệt Database & Phân quyền

- `academic_db` (chỉ user `academic_user` có quyền truy cập): `students`, `enrollments`, `outgoing_events`.
- `finance_db` (chỉ user `finance_user` có quyền truy cập): `tuition_bills` (`UNIQUE(event_id)`), `processed_events` (`PK(event_id)`), `dead_letter_logs`.
