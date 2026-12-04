import logging
from typing import Any

import httpx

from app.config import diff_ms, now_iso, settings

logger = logging.getLogger("academic.rest_client")


def send_tuition_sync(payload: dict[str, Any]) -> dict[str, Any]:
    """
    Gửi HTTP POST trực tiếp tới Finance Service REST API (phương án đồng bộ).
    Ghi nhận chính xác sent_at, response_at và duration_ms = response_at - sent_at.
    """
    url = f"{settings.FINANCE_API_URL.rstrip('/')}/api/finance/tuition-bills"
    event_id = payload.get("event_id", "UNKNOWN")
    sent_at = now_iso()

    try:
        with httpx.Client(timeout=settings.FINANCE_HTTP_TIMEOUT) as client:
            resp = client.post(url, json=payload)

        response_at = now_iso()
        duration_ms = diff_ms(sent_at, response_at)

        try:
            body = resp.json()
        except Exception:
            body = {"raw_text": resp.text}

        if resp.status_code in (200, 201):
            status_label = (
                "DUPLICATE"
                if isinstance(body, dict) and body.get("status") == "DUPLICATE"
                else "SUCCESS"
            )
            logger.info(
                "[SYNC][REST] event_id=%s http_status=%d sent_at=%s response_at=%s duration_ms=%.3f status=%s",
                event_id,
                resp.status_code,
                sent_at,
                response_at,
                duration_ms,
                status_label,
            )
            return {
                "ok": True,
                "send_status": status_label,
                "http_status": resp.status_code,
                "sent_at": sent_at,
                "response_at": response_at,
                "duration_ms": duration_ms,
                "finance_response": body,
                "error": None,
            }

        error_detail = (
            body.get("detail") if isinstance(body, dict) else str(body)
        )
        logger.warning(
            "[SYNC][REST] event_id=%s http_status=%d sent_at=%s response_at=%s duration_ms=%.3f status=FAILED error=%s",
            event_id,
            resp.status_code,
            sent_at,
            response_at,
            duration_ms,
            error_detail,
        )
        return {
            "ok": False,
            "send_status": "FAILED",
            "http_status": resp.status_code,
            "sent_at": sent_at,
            "response_at": response_at,
            "duration_ms": duration_ms,
            "finance_response": body,
            "error": f"Finance API returned HTTP {resp.status_code}: {error_detail}",
        }

    except httpx.TimeoutException as exc:
        response_at = now_iso()
        duration_ms = diff_ms(sent_at, response_at)
        error_msg = f"Timeout calling Finance API ({settings.FINANCE_HTTP_TIMEOUT}s): {exc}"
        logger.error(
            "[SYNC][REST] event_id=%s sent_at=%s response_at=%s duration_ms=%.3f status=TIMEOUT error=%s",
            event_id,
            sent_at,
            response_at,
            duration_ms,
            error_msg,
        )
        return {
            "ok": False,
            "send_status": "FAILED",
            "http_status": 504,
            "sent_at": sent_at,
            "response_at": response_at,
            "duration_ms": duration_ms,
            "finance_response": None,
            "error": error_msg,
        }

    except httpx.RequestError as exc:
        response_at = now_iso()
        duration_ms = diff_ms(sent_at, response_at)
        error_msg = f"Finance API unreachable ({url}): {exc}"
        logger.error(
            "[SYNC][REST] event_id=%s sent_at=%s response_at=%s duration_ms=%.3f status=FAILED error=%s",
            event_id,
            sent_at,
            response_at,
            duration_ms,
            error_msg,
        )
        return {
            "ok": False,
            "send_status": "FAILED",
            "http_status": 503,
            "sent_at": sent_at,
            "response_at": response_at,
            "duration_ms": duration_ms,
            "finance_response": None,
            "error": error_msg,
        }
