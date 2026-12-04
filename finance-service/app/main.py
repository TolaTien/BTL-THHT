import logging

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import RedirectResponse

from app.config import now_iso
from app.routes.finance import router as finance_router

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)

app = FastAPI(
    title="Finance Service – Chủ đề 06 (REST API + RabbitMQ Consumer)",
    description=(
        "Hệ thống Tài chính (Finance): tiếp nhận yêu cầu tạo khoản học phí qua REST API đồng bộ "
        "và RabbitMQ Consumer bất đồng bộ (Manual ACK + Idempotency + DLQ)."
    ),
    version="1.0.0",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(finance_router)


@app.get("/", include_in_schema=False)
def root():
    return RedirectResponse(url="/docs")


@app.get("/health", tags=["Health"])
def health():
    return {"service": "finance-service", "status": "UP", "timestamp": now_iso()}
