"""
Kiểm thử xử lý trùng lặp (Idempotency): TC06 (gửi lại cùng event_id qua cả RabbitMQ và REST)
"""
import time
import uuid

from common import ACADEMIC_URL, FINANCE_URL, http_json, wait_for_bill


def run_duplicate_tests() -> list[dict]:
    results = []
    eid = f"TC06-{uuid.uuid4().hex[:6].upper()}"

    # Lần 1: Gửi qua RabbitMQ
    c1, b1 = http_json(
        "POST",
        f"{ACADEMIC_URL}/api/academic/tuition-requests/async",
        {"student_id": "SV005", "semester": "2026-1", "amount": 3000000, "event_id": eid},
    )
    bill1 = wait_for_bill(eid, timeout=10)
    assert c1 == 202 and bill1 is not None, f"TC06 initial async failed: {c1} {b1}"

    # Lần 2: Gửi lại đúng event_id đó qua RabbitMQ
    c2, b2 = http_json(
        "POST",
        f"{ACADEMIC_URL}/api/academic/tuition-requests/async",
        {"student_id": "SV005", "semester": "2026-1", "amount": 3000000, "event_id": eid},
    )
    time.sleep(1.2)

    # Lần 3: Gửi tiếp cùng event_id đó qua REST API (kiểm chứng idempotency xuyên suốt cả 2 luồng!)
    c3, b3 = http_json(
        "POST",
        f"{ACADEMIC_URL}/api/academic/tuition-requests/sync",
        {"student_id": "SV005", "semester": "2026-1", "amount": 3000000, "event_id": eid},
    )

    _, bills = http_json("GET", f"{FINANCE_URL}/api/finance/tuition-bills?event_id={eid}")
    _, procs = http_json("GET", f"{FINANCE_URL}/api/finance/processed-events?limit=50")
    matched = [p for p in procs.get("items", []) if p.get("event_id") == eid]
    dup_hits = matched[0].get("duplicate_hits", 0) if matched else 0

    passed = (
        c2 == 202
        and c3 == 200
        and b3.get("send_status") == "DUPLICATE"
        and bills.get("total") == 1
        and dup_hits >= 2
    )
    results.append({
        "test_id": "TC06",
        "mode": "RABBITMQ+REST",
        "event_id": eid,
        "passed": passed,
        "sent_at": b2.get("sent_at"),
        "received_at": bill1.get("received_at"),
        "processed_or_response_at": b3.get("response_at"),
        "status": "DUPLICATE_BLOCKED",
        "note": f"Sent 3x same event_id (2x MQ + 1x REST) -> bills_in_db={bills.get('total')}, duplicate_hits={dup_hits}",
    })
    assert passed, f"TC06 failed: bills={bills.get('total')}, dup_hits={dup_hits}, rest={b3}"

    return results


if __name__ == "__main__":
    for r in run_duplicate_tests():
        print(r)
