import json
import logging
import threading
from typing import Any, Optional

import pika
from pika.exceptions import AMQPError, NackError, UnroutableError

from app.config import diff_ms, now_iso, settings

logger = logging.getLogger("academic.rabbitmq")


class RabbitMQProducer:
    """
    Thread-safe RabbitMQ Producer với đầy đủ cơ chế tin cậy:
    - Durable Exchange & Durable Queue
    - Dead Letter Exchange (DLX) & Dead Letter Queue (DLQ)
    - Persistent Message (delivery_mode=2)
    - Publisher Confirms (confirm_delivery + mandatory=True)
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._connection: Optional[pika.BlockingConnection] = None
        self._channel: Optional[pika.adapters.blocking_connection.BlockingChannel] = None

    def _connect(self) -> None:
        credentials = pika.PlainCredentials(
            settings.RABBITMQ_USER, settings.RABBITMQ_PASS
        )
        params = pika.ConnectionParameters(
            host=settings.RABBITMQ_HOST,
            port=settings.RABBITMQ_PORT,
            credentials=credentials,
            heartbeat=60,
            blocked_connection_timeout=5,
            socket_timeout=5,
            connection_attempts=2,
            retry_delay=1,
        )
        self._connection = pika.BlockingConnection(params)
        self._channel = self._connection.channel()

        # 1. Khai báo Dead Letter Exchange & Dead Letter Queue (durable=True)
        self._channel.exchange_declare(
            exchange=settings.RABBITMQ_DLX,
            exchange_type="direct",
            durable=True,
        )
        self._channel.queue_declare(
            queue=settings.RABBITMQ_DLQ,
            durable=True,
        )
        self._channel.queue_bind(
            queue=settings.RABBITMQ_DLQ,
            exchange=settings.RABBITMQ_DLX,
            routing_key=settings.RABBITMQ_DLQ_ROUTING_KEY,
        )

        # 2. Khai báo Main Exchange & Main Queue (durable=True + gắn DLX)
        self._channel.exchange_declare(
            exchange=settings.RABBITMQ_EXCHANGE,
            exchange_type="direct",
            durable=True,
        )
        self._channel.queue_declare(
            queue=settings.RABBITMQ_QUEUE,
            durable=True,
            arguments={
                "x-dead-letter-exchange": settings.RABBITMQ_DLX,
                "x-dead-letter-routing-key": settings.RABBITMQ_DLQ_ROUTING_KEY,
            },
        )
        self._channel.queue_bind(
            queue=settings.RABBITMQ_QUEUE,
            exchange=settings.RABBITMQ_EXCHANGE,
            routing_key=settings.RABBITMQ_ROUTING_KEY,
        )

        # 3. Bật Publisher Confirms để xác nhận broker đã tiếp nhận message
        self._channel.confirm_delivery()
        logger.info(
            "RabbitMQ topology initialized: exchange=%s queue=%s dlq=%s (durable=True, publisher_confirm=ON)",
            settings.RABBITMQ_EXCHANGE,
            settings.RABBITMQ_QUEUE,
            settings.RABBITMQ_DLQ,
        )

    def _ensure_channel(self) -> None:
        if (
            self._connection is None
            or self._connection.is_closed
            or self._channel is None
            or self._channel.is_closed
        ):
            self._close_quietly()
            self._connect()

    def _close_quietly(self) -> None:
        try:
            if self._channel and not self._channel.is_closed:
                self._channel.close()
        except Exception:
            pass
        try:
            if self._connection and not self._connection.is_closed:
                self._connection.close()
        except Exception:
            pass
        self._channel = None
        self._connection = None

    def ensure_topology(self) -> bool:
        with self._lock:
            try:
                self._ensure_channel()
                return True
            except Exception as exc:
                logger.warning("Could not initialize RabbitMQ topology yet: %s", exc)
                self._close_quietly()
                return False

    def publish_tuition_event(
        self,
        payload: dict[str, Any],
        simulate_crash_before_ack: bool = False,
    ) -> dict[str, Any]:
        """
        Publish message bền vững tới RabbitMQ và chờ Publisher Confirm.
        Trả về dict chứa sent_at, broker_confirmed_at, duration_ms, confirmed, error.
        """
        event_id = payload.get("event_id", "UNKNOWN")
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        headers: dict[str, Any] = {"x-retry-count": 0}
        if simulate_crash_before_ack:
            headers["x-simulate-crash-before-ack"] = True

        properties = pika.BasicProperties(
            delivery_mode=2,  # Persistent message (lưu bền vững xuống đĩa)
            content_type="application/json",
            content_encoding="utf-8",
            message_id=event_id,
            headers=headers,
        )

        with self._lock:
            sent_at = now_iso()
            last_error: Optional[str] = None

            # Thử tối đa 2 lần (nếu kết nối cũ vừa bị ngắt sẽ tự reconnect)
            for attempt in range(2):
                try:
                    self._ensure_channel()
                    sent_at = now_iso()
                    self._channel.basic_publish(
                        exchange=settings.RABBITMQ_EXCHANGE,
                        routing_key=settings.RABBITMQ_ROUTING_KEY,
                        body=body,
                        properties=properties,
                        mandatory=True,
                    )
                    broker_confirmed_at = now_iso()
                    duration_ms = diff_ms(sent_at, broker_confirmed_at)
                    logger.info(
                        "[ASYNC][PRODUCER] event_id=%s sent_at=%s broker_confirmed_at=%s duration_ms=%.3f status=PUBLISHED",
                        event_id,
                        sent_at,
                        broker_confirmed_at,
                        duration_ms,
                    )
                    return {
                        "confirmed": True,
                        "sent_at": sent_at,
                        "broker_confirmed_at": broker_confirmed_at,
                        "duration_ms": duration_ms,
                        "error": None,
                    }
                except (UnroutableError, NackError) as exc:
                    last_error = f"RabbitMQ broker did not confirm/route message: {exc}"
                    logger.error(
                        "[ASYNC][PRODUCER] event_id=%s status=PUBLISH_NACKED error=%s",
                        event_id,
                        last_error,
                    )
                    break
                except (AMQPError, OSError) as exc:
                    last_error = f"RabbitMQ connection error: {exc}"
                    logger.warning(
                        "[ASYNC][PRODUCER] attempt=%d event_id=%s error=%s",
                        attempt + 1,
                        event_id,
                        last_error,
                    )
                    self._close_quietly()

            failed_at = now_iso()
            return {
                "confirmed": False,
                "sent_at": sent_at,
                "broker_confirmed_at": None,
                "duration_ms": diff_ms(sent_at, failed_at),
                "error": last_error or "Unknown RabbitMQ publish error",
            }


producer = RabbitMQProducer()
