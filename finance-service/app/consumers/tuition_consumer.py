import json
import logging
import signal
import sys
import time

import pika
from pika.exceptions import AMQPConnectionError, ChannelClosedByBroker, StreamLostError

from app.config import now_iso, settings
from app.database.connection import SessionLocal
from app.services.billing_service import (
    PayloadValidationError,
    create_tuition_bill_idempotent,
    record_dead_letter,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("finance.consumer")

_running = True


def _handle_signal(signum, _frame):
    global _running
    logger.info("Received signal %s -> shutting down Finance Consumer gracefully...", signum)
    _running = False


signal.signal(signal.SIGINT, _handle_signal)
signal.signal(signal.SIGTERM, _handle_signal)


def _declare_topology(channel) -> None:
    # 1. Dead Letter Exchange & Dead Letter Queue (durable=True)
    channel.exchange_declare(
        exchange=settings.RABBITMQ_DLX,
        exchange_type="direct",
        durable=True,
    )
    channel.queue_declare(
        queue=settings.RABBITMQ_DLQ,
        durable=True,
    )
    channel.queue_bind(
        queue=settings.RABBITMQ_DLQ,
        exchange=settings.RABBITMQ_DLX,
        routing_key=settings.RABBITMQ_DLQ_ROUTING_KEY,
    )

    # 2. Main Exchange & Main Queue (durable=True + gắn DLX)
    channel.exchange_declare(
        exchange=settings.RABBITMQ_EXCHANGE,
        exchange_type="direct",
        durable=True,
    )
    channel.queue_declare(
        queue=settings.RABBITMQ_QUEUE,
        durable=True,
        arguments={
            "x-dead-letter-exchange": settings.RABBITMQ_DLX,
            "x-dead-letter-routing-key": settings.RABBITMQ_DLQ_ROUTING_KEY,
        },
    )
    channel.queue_bind(
        queue=settings.RABBITMQ_QUEUE,
        exchange=settings.RABBITMQ_EXCHANGE,
        routing_key=settings.RABBITMQ_ROUTING_KEY,
    )


def _process_message(ch, method, properties, body: bytes) -> None:
    received_at = now_iso()
    raw_text = body.decode("utf-8", errors="replace")
    headers = dict(properties.headers or {})
    retry_count = int(headers.get("x-retry-count", 0))
    simulate_crash = bool(headers.get("x-simulate-crash-before-ack", False))

    db = SessionLocal()
    event_id = None
    try:
        # 1. Parse JSON
        try:
            payload = json.loads(raw_text)
            if isinstance(payload, dict):
                event_id = payload.get("event_id")
        except json.JSONDecodeError as exc:
            reason = f"Malformed JSON: {exc}"
            logger.error("[CONSUMER][INVALID] %s -> NACK(requeue=False) to DLQ", reason)
            record_dead_letter(db, None, raw_text, reason, received_at, routed_to_dlq=True)
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
            return

        logger.info(
            "[CONSUMER][RECEIVED] event_id=%s delivery_tag=%s redelivered=%s retry=%d received_at=%s",
            event_id,
            method.delivery_tag,
            method.redelivered,
            retry_count,
            received_at,
        )

        # 2. Validate & ghi DB trong transaction (Idempotent)
        result = create_tuition_bill_idempotent(
            db=db,
            payload=payload,
            source_mode="RABBITMQ",
            received_at=received_at,
        )

        # 3. Hỗ trợ TC08: mô phỏng lỗi/crash SAU KHI ĐÃ COMMIT DB nhưng TRƯỚC KHI GỬI ACK
        if simulate_crash and not method.redelivered:
            logger.warning(
                "[CONSUMER][TC08-SIMULATION] event_id=%s DB đã commit (status=%s) nhưng giả lập CRASH TRƯỚC ACK! "
                "Đóng channel không ACK để RabbitMQ redeliver message...",
                event_id,
                result["status"],
            )
            # Đóng connection mà KHÔNG gọi basic_ack -> RabbitMQ sẽ redeliver ngay với redelivered=True
            ch.connection.close()
            return

        if simulate_crash and method.redelivered:
            logger.info(
                "[CONSUMER][TC08-RECOVERED] event_id=%s nhận lại qua redelivery (redelivered=True) -> "
                "Idempotency trả kết quả=%s (KHÔNG tạo bill trùng) -> gửi Manual ACK.",
                event_id,
                result["status"],
            )

        # 4. Chỉ gửi Manual ACK SAU KHI transaction DB đã commit thành công!
        ch.basic_ack(delivery_tag=method.delivery_tag)
        logger.info(
            "[CONSUMER][ACK] event_id=%s status=%s delivery_tag=%s processed_at=%s",
            event_id,
            result["status"],
            method.delivery_tag,
            result.get("processed_at"),
        )

    except PayloadValidationError as exc:
        # Lỗi dữ liệu nghiệp vụ (TC07) -> KHÔNG requeue vô hạn, đẩy thẳng sang DLQ
        reason = f"Validation error: {exc}"
        logger.warning(
            "[CONSUMER][VALIDATION_FAILED] event_id=%s reason=%s -> NACK(requeue=False) to DLQ (%s)",
            event_id,
            reason,
            settings.RABBITMQ_DLQ,
        )
        record_dead_letter(db, event_id, raw_text, reason, received_at, routed_to_dlq=True)
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)

    except Exception as exc:
        # Lỗi hệ thống tạm thời -> Retry có giới hạn, vượt quá mới đẩy sang DLQ
        db.rollback()
        next_retry = retry_count + 1
        if next_retry <= settings.RABBITMQ_MAX_RETRIES:
            logger.error(
                "[CONSUMER][TRANSIENT_ERROR] event_id=%s error=%s -> retry %d/%d",
                event_id,
                exc,
                next_retry,
                settings.RABBITMQ_MAX_RETRIES,
            )
            new_headers = dict(headers)
            new_headers["x-retry-count"] = next_retry
            new_props = pika.BasicProperties(
                delivery_mode=2,
                content_type="application/json",
                message_id=event_id,
                headers=new_headers,
            )
            ch.basic_publish(
                exchange=settings.RABBITMQ_EXCHANGE,
                routing_key=settings.RABBITMQ_ROUTING_KEY,
                body=body,
                properties=new_props,
            )
            ch.basic_ack(delivery_tag=method.delivery_tag)
        else:
            reason = f"Exceeded max retries ({settings.RABBITMQ_MAX_RETRIES}): {exc}"
            logger.error(
                "[CONSUMER][MAX_RETRY_EXCEEDED] event_id=%s -> NACK(requeue=False) to DLQ",
                event_id,
            )
            record_dead_letter(db, event_id, raw_text, reason, received_at, routed_to_dlq=True)
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
    finally:
        db.close()


def run_consumer() -> None:
    logger.info(
        "Starting Finance Consumer (host=%s queue=%s dlq=%s manual_ack=True max_retries=%d)",
        settings.RABBITMQ_HOST,
        settings.RABBITMQ_QUEUE,
        settings.RABBITMQ_DLQ,
        settings.RABBITMQ_MAX_RETRIES,
    )
    credentials = pika.PlainCredentials(settings.RABBITMQ_USER, settings.RABBITMQ_PASS)

    while _running:
        connection = None
        try:
            params = pika.ConnectionParameters(
                host=settings.RABBITMQ_HOST,
                port=settings.RABBITMQ_PORT,
                credentials=credentials,
                heartbeat=60,
                blocked_connection_timeout=10,
            )
            connection = pika.BlockingConnection(params)
            channel = connection.channel()
            _declare_topology(channel)

            # Fair dispatch: xử lý từng message một và chỉ nhận tiếp sau khi ACK
            channel.basic_qos(prefetch_count=1)
            channel.basic_consume(
                queue=settings.RABBITMQ_QUEUE,
                on_message_callback=_process_message,
                auto_ack=False,  # Manual ACK bắt buộc theo R5
            )
            logger.info("Finance Consumer connected and waiting for messages on '%s'...", settings.RABBITMQ_QUEUE)
            channel.start_consuming()
            if _running:
                logger.info("Consumer channel closed (e.g. TC08 simulated crash). Reconnecting in 1s...")
                time.sleep(1)

        except (AMQPConnectionError, StreamLostError, ChannelClosedByBroker) as exc:
            if not _running:
                break
            logger.warning("RabbitMQ connection lost/closed (%s). Reconnecting in 2s...", exc)
            time.sleep(2)
        except KeyboardInterrupt:
            break
        except Exception as exc:
            if not _running:
                break
            logger.exception("Unexpected consumer error (%s). Reconnecting in 3s...", exc)
            time.sleep(3)
        finally:
            try:
                if connection and not connection.is_closed:
                    connection.close()
            except Exception:
                pass

    logger.info("Finance Consumer stopped.")


if __name__ == "__main__":
    run_consumer()
    sys.exit(0)
