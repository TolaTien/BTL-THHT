"""
Chạy trọn bộ kiểm thử tự động TC01–TC08 + Benchmark 20 requests
và xuất báo cáo thực nghiệm ra docs/test-results/ (CSV + Markdown).
"""
import csv
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

TESTS_DIR = Path(__file__).resolve().parent
PROJECT_DIR = TESTS_DIR.parent
sys.path.insert(0, str(TESTS_DIR))

from common import ACADEMIC_URL, FINANCE_URL, http_json, wait_for_health
from test_async import run_async_tests
from test_duplicate import run_duplicate_tests
from test_sync import run_sync_tests


def main() -> int:
    print("=" * 72)
    print("BẮT ĐẦU KIỂM THỬ TÍCH HỢP TOÀN HỆ THỐNG (TC01 – TC08 + BENCHMARK)")
    print("=" * 72)

    assert wait_for_health(f"{ACADEMIC_URL}/health", timeout=20), "Academic Service không phản hồi!"
    assert wait_for_health(f"{FINANCE_URL}/health", timeout=20), "Finance API không phản hồi!"

    # Reset dữ liệu sạch trước khi chạy test
    http_json("DELETE", f"{ACADEMIC_URL}/api/academic/outgoing-events")
    http_json("DELETE", f"{FINANCE_URL}/api/finance/reset")

    all_results: list[dict] = []
    print("\n[1/4] Chạy nhóm Sync REST (TC01, TC02, TC07-REST)...")
    all_results.extend(run_sync_tests(project_dir=str(PROJECT_DIR)))

    print("[2/4] Chạy nhóm Async RabbitMQ (TC03, TC04, TC05, TC07-ASYNC, TC08)...")
    all_results.extend(run_async_tests(project_dir=str(PROJECT_DIR)))

    print("[3/4] Chạy nhóm Duplicate / Idempotency (TC06)...")
    all_results.extend(run_duplicate_tests())

    print("[4/4] Chạy Benchmark 20 yêu cầu REST vs 20 yêu cầu RabbitMQ...")
    bm_code, bm = http_json(
        "POST",
        f"{ACADEMIC_URL}/api/academic/benchmark",
        {"count": 20, "student_id": "SV001", "semester": "2026-1", "amount": 5000000},
        timeout=60.0,
    )
    assert bm_code == 200, f"Benchmark failed: HTTP {bm_code} {bm}"

    # Xuất báo cáo thực nghiệm
    out_dir = PROJECT_DIR / "docs" / "test-results"
    out_dir.mkdir(parents=True, exist_ok=True)

    csv_path = out_dir / "experiment_results.csv"
    with csv_path.open("w", newline="", encoding="utf-8-sig") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=[
                "test_id",
                "mode",
                "event_id",
                "passed",
                "sent_at",
                "received_at",
                "processed_or_response_at",
                "status",
                "note",
            ],
        )
        writer.writeheader()
        writer.writerows(all_results)

    bm_path = out_dir / "benchmark_result.json"
    bm_path.write_text(json.dumps(bm, ensure_ascii=False, indent=2), encoding="utf-8")

    vn_now = datetime.now(timezone(timedelta(hours=7))).isoformat(timespec="seconds")
    md_lines = [
        "# Kết quả kiểm thử & thực nghiệm tự động (TC01 – TC08)",
        "",
        f"- Thời điểm chạy: `{vn_now}`",
        f"- Tổng số test case: **{len(all_results)}** | Đạt: **{sum(1 for r in all_results if r['passed'])}/{len(all_results)}**",
        "",
        "## 1. Bảng kết quả Test Case (theo Mục 8.1 & 8.3)",
        "",
        "| Test ID | Phương án | event_id | Sent | Received | Processed / Response | Trạng thái | Kết quả | Ghi chú |",
        "|---|---|---|---|---|---|---|---|---|",
    ]
    for r in all_results:
        badge = "PASS" if r["passed"] else "FAIL"
        md_lines.append(
            f"| {r['test_id']} | {r['mode']} | `{r['event_id']}` | "
            f"`{r['sent_at'] or '-'}` | `{r['received_at'] or '-'}` | "
            f"`{r['processed_or_response_at'] or '-'}` | {r['status']} | **{badge}** | {r['note']} |"
        )

    rest_rt = bm["rest"]["response_time"]
    mq_pub = bm["rabbitmq"]["publish_confirm_time"]
    mq_proc = bm["rabbitmq"]["consumer_processing_time"]
    mq_e2e = bm["rabbitmq"]["end_to_end_time"]

    md_lines.extend([
        "",
        f"## 2. Kết quả Benchmark ({bm['requests_per_mode']} yêu cầu / phương án)",
        "",
        "| Chỉ số đo | Min (ms) | Avg (ms) | P95 (ms) | Max (ms) | Thành công |",
        "|---|---:|---:|---:|---:|---|",
        f"| **REST Response Time** (`response_at - sent_at`) | {rest_rt['min_ms']} | {rest_rt['avg_ms']} | {rest_rt['p95_ms']} | {rest_rt['max_ms']} | {bm['rest']['success']}/{bm['requests_per_mode']} |",
        f"| **RabbitMQ Publish Confirm** (`broker_confirmed_at - sent_at`) | {mq_pub['min_ms']} | {mq_pub['avg_ms']} | {mq_pub['p95_ms']} | {mq_pub['max_ms']} | {bm['rabbitmq']['published']}/{bm['requests_per_mode']} |",
        f"| **Consumer Processing Time** (`processed_at - received_at`) | {mq_proc['min_ms']} | {mq_proc['avg_ms']} | {mq_proc['p95_ms']} | {mq_proc['max_ms']} | {bm['rabbitmq']['processed_by_consumer']}/{bm['rabbitmq']['published']} |",
        f"| **RabbitMQ End-to-End** (`processed_at - sent_at`) | {mq_e2e['min_ms']} | {mq_e2e['avg_ms']} | {mq_e2e['p95_ms']} | {mq_e2e['max_ms']} | {bm['rabbitmq']['processed_by_consumer']}/{bm['rabbitmq']['published']} |",
        "",
        f"> **Nhận xét:** {bm['note']}",
    ])
    md_path = out_dir / "TEST_REPORT.md"
    md_path.write_text("\n".join(md_lines) + "\n", encoding="utf-8")

    print("\n" + "=" * 72)
    for r in all_results:
        print(f"  [{'PASS' if r['passed'] else 'FAIL'}] {r['test_id']:10s} | {r['status']:24s} | {r['note']}")
    print("-" * 72)
    print(f"  REST avg response time       : {rest_rt['avg_ms']} ms (p95={rest_rt['p95_ms']} ms)")
    print(f"  RabbitMQ publish confirm avg : {mq_pub['avg_ms']} ms (p95={mq_pub['p95_ms']} ms)")
    print(f"  Consumer processing avg      : {mq_proc['avg_ms']} ms")
    print(f"  RabbitMQ end-to-end avg      : {mq_e2e['avg_ms']} ms")
    print("=" * 72)
    print(f"Đã xuất báo cáo:\n - {md_path}\n - {csv_path}\n - {bm_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
