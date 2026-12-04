# Kết quả kiểm thử & thực nghiệm tự động (TC01 – TC08)

- Thời điểm chạy: `2026-12-04T09:11:03+07:00`
- Tổng số test case: **9** | Đạt: **9/9**

## 1. Bảng kết quả Test Case (theo Mục 8.1 & 8.3)

| Test ID | Phương án | event_id | Sent | Received | Processed / Response | Trạng thái | Kết quả | Ghi chú |
|---|---|---|---|---|---|---|---|---|
| TC01 | REST | `TC01-B56EB2` | `2026-12-04T09:10:24.773+07:00` | `2026-12-04T09:10:24.781+07:00` | `2026-12-04T09:10:24.796+07:00` | SUCCESS | **PASS** | HTTP 201, duration=23.0ms, bills_in_db=1 |
| TC02 | REST | `TC02-3ADE55` | `2026-12-04T09:10:27.249+07:00` | `-` | `2026-12-04T09:10:31.240+07:00` | FAILED | **PASS** | Finance API stopped -> HTTP 503 (FAILED expected) |
| TC07-REST | REST | `TC07-REST-92045` | `2026-12-04T09:10:32.684+07:00` | `-` | `2026-12-04T09:10:32.693+07:00` | REJECTED_422 | **PASS** | Invalid payload rejected with HTTP 422, bills_created=0 |
| TC03 | RABBITMQ | `TC03-5EAB39` | `2026-12-04T09:10:32.743+07:00` | `2026-12-04T09:10:32.746+07:00` | `2026-12-04T09:10:32.749+07:00` | PROCESSED | **PASS** | Publisher confirm=5.0ms, Consumer proc=3.0ms |
| TC04 | RABBITMQ | `TC04-858043` | `2026-12-04T09:10:39.482+07:00` | `-` | `2026-12-04T09:10:39.486+07:00` | QUEUED | **PASS** | Consumer stopped -> Queue Ready 0->1, durable=True |
| TC05 | RABBITMQ | `TC04-858043` | `2026-12-04T09:10:39.482+07:00` | `2026-12-04T09:10:45.239+07:00` | `2026-12-04T09:10:45.247+07:00` | PROCESSED_AFTER_RESTART | **PASS** | Consumer restarted -> bill_id=6, Queue Ready=0 |
| TC07-ASYNC | RABBITMQ | `TC07-MQ-28B15` | `2026-12-04T09:10:54.405+07:00` | `-` | `2026-12-04T09:10:54.408+07:00` | ROUTED_TO_DLQ | **PASS** | Invalid msg NACKed -> tuition.dlq Ready 0->1, bills=0 |
| TC08 | RABBITMQ | `TC08-53310B` | `2026-12-04T09:10:59.551+07:00` | `2026-12-04T09:10:59.552+07:00` | `2026-12-04T09:10:59.554+07:00` | REDELIVERED_IDEMPOTENT | **PASS** | Crash before ACK -> redelivered, bills_in_db=1, duplicate_hits=1 |
| TC06 | RABBITMQ+REST | `TC06-A901D5` | `2026-12-04T09:11:00.953+07:00` | `2026-12-04T09:11:00.929+07:00` | `2026-12-04T09:11:02.221+07:00` | DUPLICATE_BLOCKED | **PASS** | Sent 3x same event_id (2x MQ + 1x REST) -> bills_in_db=1, duplicate_hits=2 |

## 2. Kết quả Benchmark (20 yêu cầu / phương án)

| Chỉ số đo | Min (ms) | Avg (ms) | P95 (ms) | Max (ms) | Thành công |
|---|---:|---:|---:|---:|---|
| **REST Response Time** (`response_at - sent_at`) | 13.0 | 17.45 | 22.0 | 54.0 | 20/20 |
| **RabbitMQ Publish Confirm** (`broker_confirmed_at - sent_at`) | 2.0 | 3.25 | 5.0 | 7.0 | 20/20 |
| **Consumer Processing Time** (`processed_at - received_at`) | 1.0 | 1.2 | 2.0 | 2.0 | 20/20 |
| **RabbitMQ End-to-End** (`processed_at - sent_at`) | 1.0 | 1.95 | 3.0 | 3.0 | 20/20 |

> **Nhận xét:** REST đo thời gian chờ trọn vẹn đến khi Finance tạo xong hóa đơn; RabbitMQ publish_confirm_time chỉ đo thời gian Producer gửi tới Broker, còn end_to_end_time đo đến khi Consumer xử lý xong.
