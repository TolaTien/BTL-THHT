"""
Kiểm thử phương án BẤT ĐỒNG BỘ (RabbitMQ): TC03, TC04, TC05, TC07 (Async DLQ), TC08 (Crash before ACK)
"""
import time
import uuid

from common import (
    ACADEMIC_URL,
    FINANCE_URL,
    docker_compose,
    get_queue_info,
    http_json,
    wait_for_bill,
    wait_for_queue_state,
)


def run_async_tests(project_dir: str = ".") -> list[dict]:
    results = []

    # TC03: RabbitMQ và Consumer đang chạy -> gửi message hợp lệ -> Consumer xử lý & ACK
    eid3 = f"TC03-{uuid.uuid4().hex[:6].upper()}"
    code3, body3 = http_json(
        "POST",
        f"{ACADEMIC_URL}/api/academic/tuition-requests/async",
        {"student_id": "SV002", "semester": "2026-1", "amount": 6000000, "event_id": eid3},
    )
    bill3 = wait_for_bill(eid3, timeout=10)
    passed3 = code3 == 202 and body3.get("send_status") == "PUBLISHED" and bill3 is not None
    results.append({
        "test_id": "TC03",
        "mode": "RABBITMQ",
        "event_id": eid3,
        "passed": passed3,
        "sent_at": body3.get("sent_at"),
        "received_at": bill3.get("received_at") if bill3 else None,
        "processed_or_response_at": bill3.get("processed_at") if bill3 else None,
        "status": "PROCESSED" if bill3 else "MISSING",
        "note": f"Publisher confirm={body3.get('duration_ms')}ms, Consumer proc={bill3.get('processing_ms') if bill3 else None}ms",
    })
    assert passed3, f"TC03 failed: HTTP {code3}, body={body3}, bill={bill3}"

    # TC04 & TC05: Dừng Consumer -> publish -> kiểm tra Queue Ready tăng -> bật lại Consumer -> xử lý hết
    eid4 = f"TC04-{uuid.uuid4().hex[:6].upper()}"
    try:
        docker_compose("stop", "finance-consumer", cwd=project_dir)
        # Chờ RabbitMQ cập nhật số consumer về 0
        for _ in range(15):
            q_info = get_queue_info("tuition.created.queue")
            if q_info.get("consumers", 0) == 0:
                break
            time.sleep(0.5)

        ready_before = get_queue_info("tuition.created.queue").get("messages_ready", 0)
        code4, body4 = http_json(
            "POST",
            f"{ACADEMIC_URL}/api/academic/tuition-requests/async",
            {"student_id": "SV003", "semester": "2026-1", "amount": 4000000, "event_id": eid4},
        )
        q_after = wait_for_queue_state(
            "tuition.created.queue",
            lambda q: q.get("messages_ready", 0) >= ready_before + 1,
            timeout=10.0,
        )
        ready_after = q_after.get("messages_ready", 0)
        _, bill4_while_down = http_json("GET", f"{FINANCE_URL}/api/finance/tuition-bills?event_id={eid4}")

        passed4 = (
            code4 == 202
            and body4.get("send_status") == "PUBLISHED"
            and ready_after >= ready_before + 1
            and q_after.get("durable") is True
            and bill4_while_down.get("total") == 0
        )
        results.append({
            "test_id": "TC04",
            "mode": "RABBITMQ",
            "event_id": eid4,
            "passed": passed4,
            "sent_at": body4.get("sent_at"),
            "received_at": None,
            "processed_or_response_at": body4.get("broker_confirmed_at"),
            "status": "QUEUED",
            "note": f"Consumer stopped -> Queue Ready {ready_before}->{ready_after}, durable={q_after.get('durable')}",
        })
        assert passed4, f"TC04 failed: ready {ready_before}->{ready_after}, body={body4}"
    finally:
        # TC05: Bật lại Consumer -> tự động nhận message chờ, lưu DB và ACK
        docker_compose("start", "finance-consumer", cwd=project_dir)

    bill5 = wait_for_bill(eid4, timeout=15)
    q_after_start = wait_for_queue_state(
        "tuition.created.queue",
        lambda q: q.get("messages_ready", 0) == 0,
        timeout=10.0,
    )
    passed5 = bill5 is not None and q_after_start.get("messages_ready", 0) == 0
    results.append({
        "test_id": "TC05",
        "mode": "RABBITMQ",
        "event_id": eid4,
        "passed": passed5,
        "sent_at": body4.get("sent_at"),
        "received_at": bill5.get("received_at") if bill5 else None,
        "processed_or_response_at": bill5.get("processed_at") if bill5 else None,
        "status": "PROCESSED_AFTER_RESTART" if passed5 else "FAILED",
        "note": f"Consumer restarted -> bill_id={bill5.get('bill_id') if bill5 else None}, Queue Ready={q_after_start.get('messages_ready')}",
    })
    assert passed5, f"TC05 failed: bill5={bill5}, q={q_after_start}"

    # TC07 (Async DLQ): Gửi message thiếu student_id / amount <= 0 -> đẩy sang DLQ, không tạo bill
    eid7 = f"TC07-MQ-{uuid.uuid4().hex[:5].upper()}"
    dlq_before = get_queue_info("tuition.dlq").get("messages_ready", 0)
    code7, body7 = http_json(
        "POST",
        f"{ACADEMIC_URL}/api/academic/tuition-requests/async",
        {
            "student_id": "",
            "semester": "2026-1",
            "amount": -500,
            "event_id": eid7,
            "skip_academic_validation": True,
        },
    )
    q_dlq_after = wait_for_queue_state(
        "tuition.dlq",
        lambda q: q.get("messages_ready", 0) >= dlq_before + 1,
        timeout=10.0,
    )
    dlq_after = q_dlq_after.get("messages_ready", 0)
    _, bills7 = http_json("GET", f"{FINANCE_URL}/api/finance/tuition-bills?event_id={eid7}")
    _, dlq_logs = http_json("GET", f"{FINANCE_URL}/api/finance/dead-letters?limit=20")
    found_log = any(x.get("event_id") == eid7 for x in dlq_logs.get("items", []))
    passed7 = code7 == 202 and bills7.get("total") == 0 and dlq_after >= dlq_before + 1 and found_log
    results.append({
        "test_id": "TC07-ASYNC",
        "mode": "RABBITMQ",
        "event_id": eid7,
        "passed": passed7,
        "sent_at": body7.get("sent_at"),
        "received_at": None,
        "processed_or_response_at": body7.get("broker_confirmed_at"),
        "status": "ROUTED_TO_DLQ",
        "note": f"Invalid msg NACKed -> tuition.dlq Ready {dlq_before}->{dlq_after}, bills=0",
    })
    assert passed7, f"TC07-ASYNC failed: dlq {dlq_before}->{dlq_after}, found_log={found_log}"

    # TC08: Giả lập crash trước khi ACK -> RabbitMQ redeliver -> Idempotency ngăn tạo hóa đơn trùng
    eid8 = f"TC08-{uuid.uuid4().hex[:6].upper()}"
    code8, body8 = http_json(
        "POST",
        f"{ACADEMIC_URL}/api/academic/tuition-requests/async",
        {
            "student_id": "SV004",
            "semester": "2026-1",
            "amount": 7500000,
            "event_id": eid8,
            "simulate_crash_before_ack": True,
        },
    )
    bill8 = wait_for_bill(eid8, timeout=10)
    # Chờ consumer reconnect và xử lý lần redeliver (duplicate_hits phải >= 1)
    dup_hits = 0
    for _ in range(25):
        _, procs = http_json("GET", f"{FINANCE_URL}/api/finance/processed-events?limit=50")
        matched = [p for p in procs.get("items", []) if p.get("event_id") == eid8]
        if matched and matched[0].get("duplicate_hits", 0) >= 1:
            dup_hits = matched[0]["duplicate_hits"]
            break
        time.sleep(0.4)

    _, bills8 = http_json("GET", f"{FINANCE_URL}/api/finance/tuition-bills?event_id={eid8}")
    q8 = wait_for_queue_state(
        "tuition.created.queue",
        lambda q: q.get("messages_ready", 0) == 0,
        timeout=10.0,
    )
    passed8 = (
        code8 == 202
        and bills8.get("total") == 1
        and dup_hits >= 1
        and q8.get("messages_ready", 0) == 0
    )
    results.append({
        "test_id": "TC08",
        "mode": "RABBITMQ",
        "event_id": eid8,
        "passed": passed8,
        "sent_at": body8.get("sent_at"),
        "received_at": bill8.get("received_at") if bill8 else None,
        "processed_or_response_at": bill8.get("processed_at") if bill8 else None,
        "status": "REDELIVERED_IDEMPOTENT",
        "note": f"Crash before ACK -> redelivered, bills_in_db={bills8.get('total')}, duplicate_hits={dup_hits}",
    })
    assert passed8, f"TC08 failed: bills={bills8.get('total')}, dup_hits={dup_hits}, q={q8}"

    return results


if __name__ == "__main__":
    for r in run_async_tests():
        print(r)
