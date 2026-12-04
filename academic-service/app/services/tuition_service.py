import logging
import statistics
import time
import uuid
from typing import Any

import httpx
from fastapi import HTTPException
from sqlalchemy.orm import Session

from app.config import diff_ms, now_iso, settings
from app.database.models import Enrollment, OutgoingEvent
from app.rabbitmq.producer import producer
from app.schemas import BenchmarkRequest, TuitionRequestIn
from app.services.rest_client import send_tuition_sync

logger = logging.getLogger("academic.service")


def _resolve_amount(db: Session, req: TuitionRequestIn) -> float:
    if req.amount is not None:
        return float(req.amount)

    enrollment = (
        db.query(Enrollment)
        .filter(
            Enrollment.student_id == req.student_id,
            Enrollment.semester == req.semester,
        )
        .first()
    )
    if not enrollment:
        raise HTTPException(
            status_code=404,
            detail=(
                f"Không tìm thấy dữ liệu đăng ký học phần cho student_id={req.student_id}, "
                f"semester={req.semester}. Hãy truyền trực tiếp trường 'amount'."
            ),
        )
    return float(enrollment.credits) * float(enrollment.tuition_per_credit)


def _build_payload(db: Session, req: TuitionRequestIn) -> dict[str, Any]:
    amount = _resolve_amount(db, req)

    if not req.skip_academic_validation:
        if not req.student_id or not req.student_id.strip():
            raise HTTPException(
                status_code=422, detail="student_id không được để trống"
            )
        if not req.semester or not req.semester.strip():
            raise HTTPException(
                status_code=422, detail="semester không được để trống"
            )
        if amount <= 0:
            raise HTTPException(
                status_code=422, detail="amount phải lớn hơn 0"
            )

    event_id = req.event_id.strip() if req.event_id else f"EVT-{uuid.uuid4().hex[:8].upper()}"
    return {
        "event_id": event_id,
        "event_type": "tuition.created",
        "student_id": req.student_id,
        "semester": req.semester,
        "amount": amount,
        "currency": req.currency or "VND",
        "created_at": now_iso(),
    }


def process_sync_request(db: Session, req: TuitionRequestIn) -> tuple[int, dict[str, Any]]:
    payload = _build_payload(db, req)

    record = OutgoingEvent(
        event_id=payload["event_id"],
        integration_mode="REST",
        payload=payload,
        created_at=payload["created_at"],
        send_status="PENDING",
    )
    db.add(record)
    db.commit()
    db.refresh(record)

    result = send_tuition_sync(payload)

    record.sent_at = result["sent_at"]
    record.response_at = result["response_at"]
    record.duration_ms = result["duration_ms"]
    record.http_status = result["http_status"]
    record.send_status = result["send_status"]
    record.error_message = result["error"]
    db.commit()

    if result["ok"]:
        msg = (
            "Yêu cầu trùng event_id: Finance xác nhận không tạo hóa đơn mới (idempotent)."
            if result["send_status"] == "DUPLICATE"
            else "Gửi REST API thành công: Finance đã tạo khoản học phí và trả phản hồi."
        )
        return result["http_status"], {
            "event_id": payload["event_id"],
            "integration_mode": "REST",
            "send_status": result["send_status"],
            "http_status": result["http_status"],
            "created_at": payload["created_at"],
            "sent_at": result["sent_at"],
            "broker_confirmed_at": None,
            "response_at": result["response_at"],
            "duration_ms": result["duration_ms"],
            "payload": payload,
            "finance_response": result["finance_response"],
            "message": msg,
            "error_message": None,
        }

    return result["http_status"] or 503, {
        "event_id": payload["event_id"],
        "integration_mode": "REST",
        "send_status": "FAILED",
        "http_status": result["http_status"],
        "created_at": payload["created_at"],
        "sent_at": result["sent_at"],
        "broker_confirmed_at": None,
        "response_at": result["response_at"],
        "duration_ms": result["duration_ms"],
        "payload": payload,
        "finance_response": result["finance_response"],
        "message": "Gửi REST API thất bại: KHÔNG xác nhận đã tạo hóa đơn.",
        "error_message": result["error"],
    }


def process_async_request(db: Session, req: TuitionRequestIn) -> tuple[int, dict[str, Any]]:
    payload = _build_payload(db, req)

    record = OutgoingEvent(
        event_id=payload["event_id"],
        integration_mode="RABBITMQ",
        payload=payload,
        created_at=payload["created_at"],
        send_status="PENDING",
    )
    db.add(record)
    db.commit()
    db.refresh(record)

    result = producer.publish_tuition_event(
        payload=payload,
        simulate_crash_before_ack=req.simulate_crash_before_ack,
    )

    record.sent_at = result["sent_at"]
    record.broker_confirmed_at = result["broker_confirmed_at"]
    record.duration_ms = result["duration_ms"]
    record.http_status = 202 if result["confirmed"] else 503
    record.send_status = "PUBLISHED" if result["confirmed"] else "PUBLISH_FAILED"
    record.error_message = result["error"]
    db.commit()

    if result["confirmed"]:
        return 202, {
            "event_id": payload["event_id"],
            "integration_mode": "RABBITMQ",
            "send_status": "PUBLISHED",
            "http_status": 202,
            "created_at": payload["created_at"],
            "sent_at": result["sent_at"],
            "broker_confirmed_at": result["broker_confirmed_at"],
            "response_at": None,
            "duration_ms": result["duration_ms"],
            "payload": payload,
            "finance_response": None,
            "message": (
                "RabbitMQ broker đã xác nhận tiếp nhận message (Publisher Confirm). "
                "Lưu ý: điều này chưa đồng nghĩa Finance Consumer đã ghi hóa đơn xong."
            ),
            "error_message": None,
        }

    return 503, {
        "event_id": payload["event_id"],
        "integration_mode": "RABBITMQ",
        "send_status": "PUBLISH_FAILED",
        "http_status": 503,
        "created_at": payload["created_at"],
        "sent_at": result["sent_at"],
        "broker_confirmed_at": None,
        "response_at": None,
        "duration_ms": result["duration_ms"],
        "payload": payload,
        "finance_response": None,
        "message": "Publish tới RabbitMQ thất bại.",
        "error_message": result["error"],
    }


def _summarize(values: list[float]) -> dict[str, Any]:
    if not values:
        return {"count": 0, "min_ms": None, "avg_ms": None, "p95_ms": None, "max_ms": None}
    sorted_v = sorted(values)
    p95_idx = min(len(sorted_v) - 1, int(round(0.95 * (len(sorted_v) - 1))))
    return {
        "count": len(sorted_v),
        "min_ms": round(sorted_v[0], 3),
        "avg_ms": round(statistics.mean(sorted_v), 3),
        "p95_ms": round(sorted_v[p95_idx], 3),
        "max_ms": round(sorted_v[-1], 3),
    }


def run_benchmark(db: Session, req: BenchmarkRequest) -> dict[str, Any]:
    """
    Chạy thực nghiệm so sánh N yêu cầu cho cả REST và RabbitMQ trong cùng điều kiện (Mục 8.2).
    """
    batch_id = uuid.uuid4().hex[:6].upper()
    rest_durations: list[float] = []
    rest_success = 0
    rest_failed = 0

    async_publish_durations: list[float] = []
    async_published = 0
    async_failed = 0
    async_sent_map: dict[str, str] = {}

    # 1. Chạy N yêu cầu REST
    t_rest_start = time.perf_counter()
    for i in range(1, req.count + 1):
        sub_req = TuitionRequestIn(
            student_id=req.student_id,
            semester=req.semester,
            amount=req.amount,
            event_id=f"BM-{batch_id}-REST-{i:03d}",
        )
        status_code, data = process_sync_request(db, sub_req)
        if status_code in (200, 201) and data.get("duration_ms") is not None:
            rest_success += 1
            rest_durations.append(float(data["duration_ms"]))
        else:
            rest_failed += 1
    rest_total_ms = round((time.perf_counter() - t_rest_start) * 1000.0, 3)

    # 2. Chạy N yêu cầu RabbitMQ
    t_async_start = time.perf_counter()
    for i in range(1, req.count + 1):
        eid = f"BM-{batch_id}-MQ-{i:03d}"
        sub_req = TuitionRequestIn(
            student_id=req.student_id,
            semester=req.semester,
            amount=req.amount,
            event_id=eid,
        )
        status_code, data = process_async_request(db, sub_req)
        if status_code == 202 and data.get("duration_ms") is not None:
            async_published += 1
            async_publish_durations.append(float(data["duration_ms"]))
            if data.get("sent_at"):
                async_sent_map[eid] = data["sent_at"]
        else:
            async_failed += 1
    async_publish_total_ms = round((time.perf_counter() - t_async_start) * 1000.0, 3)

    # 3. Đợi tối đa 5 giây để Finance Consumer xử lý xong batch rồi đo Consumer processing time & End-to-End time
    consumer_proc_durations: list[float] = []
    async_e2e_durations: list[float] = []
    async_processed_count = 0

    if async_sent_map:
        deadline = time.time() + 5.0
        bills_by_eid: dict[str, dict[str, Any]] = {}
        while time.time() < deadline:
            try:
                with httpx.Client(timeout=2.0) as client:
                    resp = client.get(
                        f"{settings.FINANCE_API_URL.rstrip('/')}/api/finance/tuition-bills",
                        params={"limit": max(200, req.count * 3)},
                    )
                if resp.status_code == 200:
                    bills = resp.json().get("items", [])
                    bills_by_eid = {
                        b["event_id"]: b
                        for b in bills
                        if b.get("event_id") in async_sent_map
                    }
                    if len(bills_by_eid) >= len(async_sent_map):
                        break
            except Exception:
                break
            time.sleep(0.25)

        async_processed_count = len(bills_by_eid)
        for eid, bill in bills_by_eid.items():
            if bill.get("processing_ms") is not None:
                consumer_proc_durations.append(float(bill["processing_ms"]))
            if bill.get("processed_at") and eid in async_sent_map:
                e2e = diff_ms(async_sent_map[eid], bill["processed_at"])
                if e2e >= 0:
                    async_e2e_durations.append(e2e)

    return {
        "batch_id": batch_id,
        "requests_per_mode": req.count,
        "executed_at": now_iso(),
        "rest": {
            "success": rest_success,
            "failed": rest_failed,
            "total_batch_ms": rest_total_ms,
            "response_time": _summarize(rest_durations),
        },
        "rabbitmq": {
            "published": async_published,
            "publish_failed": async_failed,
            "processed_by_consumer": async_processed_count,
            "total_publish_batch_ms": async_publish_total_ms,
            "publish_confirm_time": _summarize(async_publish_durations),
            "consumer_processing_time": _summarize(consumer_proc_durations),
            "end_to_end_time": _summarize(async_e2e_durations),
        },
        "note": (
            "REST đo thời gian chờ trọn vẹn đến khi Finance tạo xong hóa đơn; "
            "RabbitMQ publish_confirm_time chỉ đo thời gian Producer gửi tới Broker, "
            "còn end_to_end_time đo đến khi Consumer xử lý xong."
        ),
    }
