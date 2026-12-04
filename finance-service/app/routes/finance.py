from typing import Any, Optional

from fastapi import APIRouter, Body, Depends, HTTPException, Query
from fastapi.responses import JSONResponse
from sqlalchemy.orm import Session

from app.config import now_iso
from app.database.connection import get_db
from app.database.models import DeadLetterLog, ProcessedEvent, TuitionBill
from app.services.billing_service import (
    PayloadValidationError,
    create_tuition_bill_idempotent,
)

router = APIRouter(prefix="/api/finance", tags=["Finance Service (Thành viên 2)"])


@router.post(
    "/tuition-bills",
    summary="Nhận yêu cầu tạo khoản học phí qua REST API (Đồng bộ)",
)
def create_tuition_bill(
    payload: dict[str, Any] = Body(
        ...,
        example={
            "event_id": "EVT-001",
            "event_type": "tuition.created",
            "student_id": "SV001",
            "semester": "2026-1",
            "amount": 5000000,
            "currency": "VND",
            "created_at": "2026-11-29T10:00:00+07:00",
        },
    ),
    db: Session = Depends(get_db),
):
    received_at = now_iso()
    try:
        result = create_tuition_bill_idempotent(
            db=db,
            payload=payload,
            source_mode="REST",
            received_at=received_at,
        )
    except PayloadValidationError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc

    status_code = 201 if result["status"] == "CREATED" else 200
    return JSONResponse(status_code=status_code, content=result)


@router.get("/tuition-bills", summary="Danh sách khoản học phí đã lưu trong finance_db")
def list_tuition_bills(
    student_id: Optional[str] = Query(default=None),
    source_mode: Optional[str] = Query(default=None, description="REST hoặc RABBITMQ"),
    event_id: Optional[str] = Query(default=None),
    limit: int = Query(default=50, ge=1, le=500),
    db: Session = Depends(get_db),
):
    q = db.query(TuitionBill)
    if student_id:
        q = q.filter(TuitionBill.student_id == student_id)
    if source_mode:
        q = q.filter(TuitionBill.source_mode == source_mode.upper())
    if event_id:
        q = q.filter(TuitionBill.event_id == event_id)
    total = q.count()
    rows = q.order_by(TuitionBill.bill_id.desc()).limit(limit).all()
    return {
        "total": total,
        "items": [
            {
                "bill_id": r.bill_id,
                "event_id": r.event_id,
                "student_id": r.student_id,
                "semester": r.semester,
                "amount": float(r.amount),
                "currency": r.currency,
                "source_mode": r.source_mode,
                "status": r.status,
                "created_at": r.created_at,
                "received_at": r.received_at,
                "processed_at": r.processed_at,
                "processing_ms": r.processing_ms,
            }
            for r in rows
        ],
    }


@router.get("/processed-events", summary="Bảng processed_events (dấu vết chống xử lý trùng)")
def list_processed_events(
    limit: int = Query(default=50, ge=1, le=500),
    db: Session = Depends(get_db),
):
    total = db.query(ProcessedEvent).count()
    rows = (
        db.query(ProcessedEvent)
        .order_by(ProcessedEvent.processed_at.desc())
        .limit(limit)
        .all()
    )
    return {
        "total": total,
        "items": [
            {
                "event_id": r.event_id,
                "source_mode": r.source_mode,
                "received_at": r.received_at,
                "processed_at": r.processed_at,
                "result": r.result,
                "duplicate_hits": r.duplicate_hits,
                "details": r.details,
            }
            for r in rows
        ],
    }


@router.get("/dead-letters", summary="Nhật ký message lỗi đã bị từ chối / đẩy sang DLQ")
def list_dead_letters(
    limit: int = Query(default=50, ge=1, le=500),
    db: Session = Depends(get_db),
):
    rows = (
        db.query(DeadLetterLog)
        .order_by(DeadLetterLog.id.desc())
        .limit(limit)
        .all()
    )
    return {
        "total": len(rows),
        "items": [
            {
                "id": r.id,
                "event_id": r.event_id,
                "raw_payload": r.raw_payload,
                "reason": r.reason,
                "received_at": r.received_at,
                "routed_to_dlq": r.routed_to_dlq,
            }
            for r in rows
        ],
    }


@router.delete("/reset", summary="Xóa dữ liệu finance_db để reset sạch trước khi demo")
def reset_finance_db(db: Session = Depends(get_db)):
    b_cnt = db.query(TuitionBill).delete()
    p_cnt = db.query(ProcessedEvent).delete()
    d_cnt = db.query(DeadLetterLog).delete()
    db.commit()
    return {
        "deleted_bills": b_cnt,
        "deleted_processed_events": p_cnt,
        "deleted_dead_letters": d_cnt,
        "reset_at": now_iso(),
    }
