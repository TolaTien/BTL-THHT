import logging
from decimal import Decimal
from typing import Any, Optional

from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.config import diff_ms, now_iso
from app.database.models import DeadLetterLog, ProcessedEvent, TuitionBill

logger = logging.getLogger("finance.billing")


class PayloadValidationError(ValueError):
    """Lỗi dữ liệu đầu vào không hợp lệ (TC07)."""


def validate_tuition_payload(payload: Any) -> dict[str, Any]:
    if not isinstance(payload, dict):
        raise PayloadValidationError("Payload phải là JSON object")

    required_fields = [
        "event_id",
        "event_type",
        "student_id",
        "semester",
        "amount",
        "currency",
        "created_at",
    ]
    missing = [f for f in required_fields if f not in payload or payload[f] is None]
    if missing:
        raise PayloadValidationError(f"Thiếu trường bắt buộc: {', '.join(missing)}")

    event_id = str(payload["event_id"]).strip()
    student_id = str(payload["student_id"]).strip()
    semester = str(payload["semester"]).strip()
    currency = str(payload["currency"]).strip()
    event_type = str(payload["event_type"]).strip()
    created_at = str(payload["created_at"]).strip()

    if not event_id:
        raise PayloadValidationError("event_id không được để trống")
    if not student_id:
        raise PayloadValidationError("student_id không được để trống")
    if not semester:
        raise PayloadValidationError("semester không được để trống")
    if event_type != "tuition.created":
        raise PayloadValidationError(f"event_type không hỗ trợ: {event_type}")

    try:
        amount = Decimal(str(payload["amount"]))
    except Exception as exc:
        raise PayloadValidationError(f"amount không phải số hợp lệ: {payload['amount']}") from exc

    if amount <= 0:
        raise PayloadValidationError(f"amount phải lớn hơn 0 (nhận được: {amount})")

    return {
        "event_id": event_id,
        "event_type": event_type,
        "student_id": student_id,
        "semester": semester,
        "amount": amount,
        "currency": currency or "VND",
        "created_at": created_at,
    }


def _bill_to_dict(bill: TuitionBill) -> dict[str, Any]:
    return {
        "bill_id": bill.bill_id,
        "event_id": bill.event_id,
        "student_id": bill.student_id,
        "semester": bill.semester,
        "amount": float(bill.amount),
        "currency": bill.currency,
        "source_mode": bill.source_mode,
        "status": bill.status,
        "created_at": bill.created_at,
        "received_at": bill.received_at,
        "processed_at": bill.processed_at,
        "processing_ms": bill.processing_ms,
    }


def create_tuition_bill_idempotent(
    db: Session,
    payload: dict[str, Any],
    source_mode: str,
    received_at: str,
) -> dict[str, Any]:
    """
    Tạo khoản học phí trong cùng một database transaction với kiểm tra idempotency theo event_id.
    - Nếu event_id đã tồn tại trong processed_events -> tăng duplicate_hits, KHÔNG tạo bill thứ hai.
    - Nếu chưa tồn tại -> chèn cả tuition_bills và processed_events rồi commit.
    """
    clean = validate_tuition_payload(payload)
    event_id = clean["event_id"]

    existing_proc = (
        db.query(ProcessedEvent)
        .filter(ProcessedEvent.event_id == event_id)
        .first()
    )
    if existing_proc:
        existing_proc.duplicate_hits = (existing_proc.duplicate_hits or 0) + 1
        existing_proc.details = (
            f"Duplicate received via {source_mode} at {received_at} "
            f"(total duplicates={existing_proc.duplicate_hits})"
        )
        db.commit()

        existing_bill = (
            db.query(TuitionBill)
            .filter(TuitionBill.event_id == event_id)
            .first()
        )
        logger.warning(
            "[%s][IDEMPOTENT] event_id=%s already processed -> skipped duplicate creation (duplicate_hits=%d)",
            source_mode,
            event_id,
            existing_proc.duplicate_hits,
        )
        return {
            "status": "DUPLICATE",
            "event_id": event_id,
            "duplicate_hits": existing_proc.duplicate_hits,
            "received_at": received_at,
            "processed_at": existing_proc.processed_at,
            "bill": _bill_to_dict(existing_bill) if existing_bill else None,
            "message": f"Event {event_id} đã được xử lý trước đó. Bỏ qua để tránh tạo hóa đơn trùng.",
        }

    processed_at = now_iso()
    processing_ms = diff_ms(received_at, processed_at)

    bill = TuitionBill(
        event_id=event_id,
        student_id=clean["student_id"],
        semester=clean["semester"],
        amount=clean["amount"],
        currency=clean["currency"],
        source_mode=source_mode,
        status="UNPAID",
        created_at=clean["created_at"],
        received_at=received_at,
        processed_at=processed_at,
        processing_ms=processing_ms,
    )
    proc = ProcessedEvent(
        event_id=event_id,
        source_mode=source_mode,
        received_at=received_at,
        processed_at=processed_at,
        result="PROCESSED",
        duplicate_hits=0,
        details=f"Created bill via {source_mode}",
    )

    try:
        db.add(bill)
        db.add(proc)
        db.commit()
        db.refresh(bill)
        logger.info(
            "[%s][FINANCE] CREATED bill_id=%d event_id=%s student_id=%s amount=%s received_at=%s processed_at=%s processing_ms=%.3f",
            source_mode,
            bill.bill_id,
            event_id,
            bill.student_id,
            bill.amount,
            received_at,
            processed_at,
            processing_ms,
        )
        return {
            "status": "CREATED",
            "event_id": event_id,
            "duplicate_hits": 0,
            "received_at": received_at,
            "processed_at": processed_at,
            "processing_ms": processing_ms,
            "bill": _bill_to_dict(bill),
            "message": "Tạo khoản học phí thành công.",
        }
    except IntegrityError:
        # Chống race condition khi 2 luồng gửi cùng event_id tại đúng 1 thời điểm
        db.rollback()
        existing_proc = (
            db.query(ProcessedEvent)
            .filter(ProcessedEvent.event_id == event_id)
            .first()
        )
        if existing_proc:
            existing_proc.duplicate_hits = (existing_proc.duplicate_hits or 0) + 1
            db.commit()
        existing_bill = (
            db.query(TuitionBill)
            .filter(TuitionBill.event_id == event_id)
            .first()
        )
        logger.warning(
            "[%s][IDEMPOTENT-RACE] event_id=%s caught UNIQUE constraint -> prevented duplicate bill",
            source_mode,
            event_id,
        )
        return {
            "status": "DUPLICATE",
            "event_id": event_id,
            "duplicate_hits": existing_proc.duplicate_hits if existing_proc else 1,
            "received_at": received_at,
            "processed_at": existing_proc.processed_at if existing_proc else now_iso(),
            "bill": _bill_to_dict(existing_bill) if existing_bill else None,
            "message": f"Event {event_id} bị trùng (race condition caught by UNIQUE constraint).",
        }


def record_dead_letter(
    db: Session,
    event_id: Optional[str],
    raw_payload: str,
    reason: str,
    received_at: str,
    routed_to_dlq: bool = True,
) -> None:
    try:
        dl = DeadLetterLog(
            event_id=event_id,
            raw_payload=raw_payload,
            reason=reason,
            received_at=received_at,
            routed_to_dlq=routed_to_dlq,
        )
        db.add(dl)
        db.commit()
    except Exception as exc:
        db.rollback()
        logger.error("Failed to record dead_letter_logs: %s", exc)
