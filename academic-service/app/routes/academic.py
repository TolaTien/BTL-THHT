from typing import Any, Optional

import httpx
from fastapi import APIRouter, Depends, Query
from fastapi.responses import JSONResponse
from sqlalchemy.orm import Session

from app.config import now_iso, settings
from app.database.connection import get_db
from app.database.models import Enrollment, OutgoingEvent, Student
from app.schemas import BenchmarkRequest, TuitionRequestIn
from app.services.tuition_service import (
    process_async_request,
    process_sync_request,
    run_benchmark,
)

router = APIRouter(prefix="/api/academic", tags=["Academic Service (Thành viên 1)"])


@router.get("/students", summary="Danh sách sinh viên & đăng ký học phần giả lập")
def list_students(db: Session = Depends(get_db)):
    students = db.query(Student).order_by(Student.student_id.asc()).all()
    items = []
    for st in students:
        enrollments = (
            db.query(Enrollment)
            .filter(Enrollment.student_id == st.student_id)
            .all()
        )
        items.append(
            {
                "student_id": st.student_id,
                "full_name": st.full_name,
                "major": st.major,
                "enrollments": [
                    {
                        "enrollment_id": e.enrollment_id,
                        "semester": e.semester,
                        "credits": e.credits,
                        "tuition_per_credit": float(e.tuition_per_credit),
                        "estimated_amount": float(e.credits) * float(e.tuition_per_credit),
                    }
                    for e in enrollments
                ],
            }
        )
    return {"total": len(items), "items": items}


@router.get("/outgoing-events", summary="Lịch sử sự kiện đã gửi từ Academic (có timestamp)")
def list_outgoing_events(
    mode: Optional[str] = Query(default=None, description="Lọc theo REST hoặc RABBITMQ"),
    status: Optional[str] = Query(default=None, description="Lọc theo send_status"),
    limit: int = Query(default=50, ge=1, le=500),
    db: Session = Depends(get_db),
):
    q = db.query(OutgoingEvent)
    if mode:
        q = q.filter(OutgoingEvent.integration_mode == mode.upper())
    if status:
        q = q.filter(OutgoingEvent.send_status == status.upper())
    rows = q.order_by(OutgoingEvent.id.desc()).limit(limit).all()
    return {
        "total": len(rows),
        "items": [
            {
                "id": r.id,
                "event_id": r.event_id,
                "integration_mode": r.integration_mode,
                "payload": r.payload,
                "created_at": r.created_at,
                "sent_at": r.sent_at,
                "broker_confirmed_at": r.broker_confirmed_at,
                "response_at": r.response_at,
                "duration_ms": r.duration_ms,
                "http_status": r.http_status,
                "send_status": r.send_status,
                "error_message": r.error_message,
            }
            for r in rows
        ],
    }


@router.delete("/outgoing-events", summary="Xóa log outgoing_events để reset trước khi demo")
def reset_outgoing_events(db: Session = Depends(get_db)):
    deleted = db.query(OutgoingEvent).delete()
    db.commit()
    return {"deleted": deleted, "reset_at": now_iso()}


@router.post(
    "/tuition-requests/sync",
    summary="[Đồng bộ] Tạo yêu cầu học phí và gọi trực tiếp Finance REST API",
)
def create_tuition_sync(req: TuitionRequestIn, db: Session = Depends(get_db)):
    status_code, body = process_sync_request(db, req)
    return JSONResponse(status_code=status_code, content=body)


@router.post(
    "/tuition-requests/async",
    summary="[Bất đồng bộ] Tạo yêu cầu học phí và publish message tới RabbitMQ",
)
def create_tuition_async(req: TuitionRequestIn, db: Session = Depends(get_db)):
    status_code, body = process_async_request(db, req)
    return JSONResponse(status_code=status_code, content=body)


@router.post(
    "/benchmark",
    summary="Chạy thực nghiệm so sánh N yêu cầu REST vs RabbitMQ (Mục 8.2)",
)
def benchmark_sync_vs_async(req: BenchmarkRequest, db: Session = Depends(get_db)):
    return run_benchmark(db, req)


@router.get(
    "/system-status",
    summary="Tổng hợp trạng thái Academic, Finance API, RabbitMQ Queues cho Dashboard",
)
def system_status(db: Session = Depends(get_db)):
    academic_events_count = db.query(OutgoingEvent).count()

    # 1. Kiểm tra Finance API
    finance_status: dict[str, Any] = {"online": False, "bills": [], "processed_events": [], "dlq_logs": []}
    try:
        with httpx.Client(timeout=2.0) as client:
            h = client.get(f"{settings.FINANCE_API_URL.rstrip('/')}/health")
            if h.status_code == 200:
                finance_status["online"] = True
                bills_r = client.get(
                    f"{settings.FINANCE_API_URL.rstrip('/')}/api/finance/tuition-bills",
                    params={"limit": 30},
                )
                proc_r = client.get(
                    f"{settings.FINANCE_API_URL.rstrip('/')}/api/finance/processed-events",
                    params={"limit": 30},
                )
                dlq_r = client.get(
                    f"{settings.FINANCE_API_URL.rstrip('/')}/api/finance/dead-letters",
                    params={"limit": 20},
                )
                if bills_r.status_code == 200:
                    finance_status["bills"] = bills_r.json().get("items", [])
                    finance_status["bills_total"] = bills_r.json().get("total", 0)
                if proc_r.status_code == 200:
                    finance_status["processed_events"] = proc_r.json().get("items", [])
                if dlq_r.status_code == 200:
                    finance_status["dlq_logs"] = dlq_r.json().get("items", [])
    except Exception as exc:
        finance_status["error"] = str(exc)

    # 2. Kiểm tra RabbitMQ Management HTTP API
    rabbitmq_status: dict[str, Any] = {"online": False, "main_queue": None, "dlq": None}
    try:
        auth = (settings.RABBITMQ_USER, settings.RABBITMQ_PASS)
        with httpx.Client(timeout=2.0, auth=auth) as client:
            q_main = client.get(
                f"{settings.RABBITMQ_API_URL.rstrip('/')}/queues/%2F/{settings.RABBITMQ_QUEUE}"
            )
            q_dlq = client.get(
                f"{settings.RABBITMQ_API_URL.rstrip('/')}/queues/%2F/{settings.RABBITMQ_DLQ}"
            )
            if q_main.status_code == 200:
                qm = q_main.json()
                rabbitmq_status["online"] = True
                rabbitmq_status["main_queue"] = {
                    "name": qm.get("name"),
                    "durable": qm.get("durable"),
                    "messages_ready": qm.get("messages_ready", 0),
                    "messages_unacknowledged": qm.get("messages_unacknowledged", 0),
                    "consumers": qm.get("consumers", 0),
                    "state": qm.get("state"),
                }
            if q_dlq.status_code == 200:
                qd = q_dlq.json()
                rabbitmq_status["online"] = True
                rabbitmq_status["dlq"] = {
                    "name": qd.get("name"),
                    "durable": qd.get("durable"),
                    "messages_ready": qd.get("messages_ready", 0),
                    "messages_unacknowledged": qd.get("messages_unacknowledged", 0),
                }
    except Exception as exc:
        rabbitmq_status["error"] = str(exc)

    return {
        "checked_at": now_iso(),
        "academic": {"online": True, "outgoing_events_count": academic_events_count},
        "finance_api": finance_status,
        "rabbitmq": rabbitmq_status,
    }
