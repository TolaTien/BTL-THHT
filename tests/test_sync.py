"""
Kiểm thử phương án ĐỒNG BỘ (REST API): TC01, TC02, TC07 (Sync)
"""
import time
import uuid

from common import ACADEMIC_URL, FINANCE_URL, docker_compose, http_json, wait_for_health


def run_sync_tests(project_dir: str = ".") -> list[dict]:
    results = []

    # TC01: REST thành công khi Finance API đang chạy
    eid1 = f"TC01-{uuid.uuid4().hex[:6].upper()}"
    code, body = http_json(
        "POST",
        f"{ACADEMIC_URL}/api/academic/tuition-requests/sync",
        {"student_id": "SV001", "semester": "2026-1", "amount": 5000000, "event_id": eid1},
    )
    b_code, bills = http_json("GET", f"{FINANCE_URL}/api/finance/tuition-bills?event_id={eid1}")
    passed = code == 201 and b_code == 200 and bills.get("total") == 1
    results.append({
        "test_id": "TC01",
        "mode": "REST",
        "event_id": eid1,
        "passed": passed,
        "sent_at": body.get("sent_at"),
        "received_at": (body.get("finance_response") or {}).get("received_at"),
        "processed_or_response_at": body.get("response_at"),
        "status": body.get("send_status"),
        "note": f"HTTP {code}, duration={body.get('duration_ms')}ms, bills_in_db={bills.get('total')}",
    })
    assert passed, f"TC01 failed: HTTP {code}, body={body}"

    # TC02: REST thất bại khi Finance API tạm dừng
    eid2 = f"TC02-{uuid.uuid4().hex[:6].upper()}"
    try:
        docker_compose("stop", "finance-api", cwd=project_dir)
        time.sleep(1.5)
        code2, body2 = http_json(
            "POST",
            f"{ACADEMIC_URL}/api/academic/tuition-requests/sync",
            {"student_id": "SV001", "semester": "2026-1", "amount": 5000000, "event_id": eid2},
        )
        passed2 = code2 in (503, 504) and body2.get("send_status") == "FAILED"
        results.append({
            "test_id": "TC02",
            "mode": "REST",
            "event_id": eid2,
            "passed": passed2,
            "sent_at": body2.get("sent_at"),
            "received_at": None,
            "processed_or_response_at": body2.get("response_at"),
            "status": body2.get("send_status"),
            "note": f"Finance API stopped -> HTTP {code2} (FAILED expected)",
        })
        assert passed2, f"TC02 failed: HTTP {code2}, body={body2}"
    finally:
        docker_compose("start", "finance-api", cwd=project_dir)
        assert wait_for_health(f"{FINANCE_URL}/health", timeout=20), "Finance API did not recover"

    # TC07 (REST): Dữ liệu sai (amount <= 0) bị Finance từ chối HTTP 422
    eid7 = f"TC07-REST-{uuid.uuid4().hex[:5].upper()}"
    code7, body7 = http_json(
        "POST",
        f"{ACADEMIC_URL}/api/academic/tuition-requests/sync",
        {
            "student_id": "",
            "semester": "2026-1",
            "amount": -1000,
            "event_id": eid7,
            "skip_academic_validation": True,
        },
    )
    _, bills7 = http_json("GET", f"{FINANCE_URL}/api/finance/tuition-bills?event_id={eid7}")
    passed7 = code7 == 422 and bills7.get("total") == 0
    results.append({
        "test_id": "TC07-REST",
        "mode": "REST",
        "event_id": eid7,
        "passed": passed7,
        "sent_at": body7.get("sent_at"),
        "received_at": None,
        "processed_or_response_at": body7.get("response_at"),
        "status": "REJECTED_422",
        "note": f"Invalid payload rejected with HTTP {code7}, bills_created=0",
    })
    assert passed7, f"TC07-REST failed: HTTP {code7}, body={body7}"

    return results


if __name__ == "__main__":
    for r in run_sync_tests():
        print(r)
