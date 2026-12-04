# Kiến trúc Tổng thể & Luồng Dữ liệu – Chủ đề 06

## 1. Sơ đồ Kiến trúc Hệ thống

```mermaid
flowchart LR
    Client["Client / Postman / Live Dashboard"]
    subgraph Academic["Academic Service (:8000)"]
        AcAPI["FastAPI Endpoints"]
        RestCli["HTTP Client (httpx)"]
        Prod["RabbitMQ Producer (pika)<br/>Publisher Confirm + Persistent"]
    end

    AcDB[("academic_db<br/>(academic_user)")]

    subgraph Broker["RabbitMQ Middleware (:5672 / :15672)"]
        Ex["tuition.exchange<br/>(direct, durable)"]
        Q["tuition.created.queue<br/>(durable)"]
        DLX["tuition.dlx"]
        DLQ["tuition.dlq<br/>(durable)"]
    end

    subgraph Finance["Finance Service (Tách 2 container độc lập)"]
        FinAPI["finance-api (:8001)<br/>REST Endpoint"]
        FinCon["finance-consumer<br/>Manual ACK + Idempotency"]
    end

    FinDB[("finance_db<br/>(finance_user)")]

    Client --> AcAPI
    AcAPI --> AcDB
    AcAPI -- "Luồng 1: Đồng bộ" --> RestCli
    RestCli -- "HTTP POST" --> FinAPI
    FinAPI --> FinDB

    AcAPI -- "Luồng 2: Bất đồng bộ" --> Prod
    Prod -- "AMQP (delivery_mode=2)" --> Ex
    Ex -- "tuition.created" --> Q
    Q -- "Consume (auto_ack=False)" --> FinCon
    FinCon -- "DB Commit -> Manual ACK" --> FinDB
    Q -. "NACK (requeue=False)<br/>TC07 Invalid / Max Retry" .-> DLX
    DLX --> DLQ
```

## 2. Luồng Đồng bộ (REST API – Request/Response)

```mermaid
sequenceDiagram
    participant C as Client / Dashboard
    participant A as Academic Service
    participant ADB as academic_db
    participant F as Finance REST API
    participant FDB as finance_db

    C->>A: POST /api/academic/tuition-requests/sync
    A->>ADB: INSERT outgoing_events (PENDING)
    A->>F: HTTP POST /api/finance/tuition-bills (ghi sent_at)
    alt Finance đang chạy & dữ liệu hợp lệ (TC01)
        F->>FDB: Transaction: check processed_events + INSERT tuition_bills
        F-->>A: HTTP 201 Created (received_at, processed_at)
        A->>ADB: UPDATE outgoing_events (SUCCESS, response_at, duration_ms)
        A-->>C: HTTP 201 + Timestamps
    else Finance API đang tắt (TC02)
        F--xA: Connection refused / Timeout
        A->>ADB: UPDATE outgoing_events (FAILED, error_message)
        A-->>C: HTTP 503 Service Unavailable (Không báo tạo thành công)
    end
```

## 3. Luồng Bất đồng bộ (RabbitMQ – MOM) & Phục hồi khi Consumer dừng (TC04–TC05)

```mermaid
sequenceDiagram
    participant C as Client / Dashboard
    participant A as Academic Producer
    participant MQ as RabbitMQ (Durable Queue)
    participant FC as Finance Consumer
    participant FDB as finance_db

    Note over FC: TC04: Dừng finance-consumer
    C->>A: POST /api/academic/tuition-requests/async
    A->>MQ: Publish (delivery_mode=2, mandatory=True)
    MQ-->>A: Publisher Confirm (broker_confirmed_at)
    A-->>C: HTTP 202 Accepted (Message nằm trong Queue Ready)
    Note over MQ: Message chờ an toàn trong tuition.created.queue

    Note over FC: TC05: Khởi động lại finance-consumer
    FC->>MQ: Kết nối lại & consume (auto_ack=False)
    MQ->>FC: Deliver message
    FC->>FDB: Transaction: check event_id + INSERT tuition_bills + processed_events
    FDB-->>FC: COMMIT OK
    FC->>MQ: basic_ack (chỉ gửi SAU KHI commit DB)
```

## 4. Luồng Redelivery & Idempotency khi Crash trước ACK (TC08)

```mermaid
sequenceDiagram
    participant MQ as RabbitMQ Queue
    participant FC as Finance Consumer
    participant FDB as finance_db

    MQ->>FC: Deliver EVT-TC08 (redelivered=False)
    FC->>FDB: INSERT tuition_bills + processed_events -> COMMIT OK
    Note over FC: Giả lập crash / mất kết nối TRƯỚC KHI gửi basic_ack!
    FC--xMQ: Connection closed without ACK
    Note over MQ: RabbitMQ đánh dấu message chưa ACK -> Redeliver!
    MQ->>FC: Redeliver EVT-TC08 (redelivered=True)
    FC->>FDB: Kiểm tra processed_events -> ĐÃ TỒN TẠI (duplicate_hits += 1)
    Note over FC: KHÔNG tạo hóa đơn thứ hai!
    FC->>MQ: basic_ack -> Hoàn tất an toàn
```
