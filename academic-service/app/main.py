import logging
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, RedirectResponse

from app.config import now_iso
from app.rabbitmq.producer import producer
from app.routes.academic import router as academic_router

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("academic.main")

STATIC_DIR = Path(__file__).resolve().parent / "static"


@asynccontextmanager
async def lifespan(_app: FastAPI):
    logger.info("Starting Academic Service...")
    producer.ensure_topology()
    yield
    logger.info("Shutting down Academic Service...")


app = FastAPI(
    title="Academic Service – Chủ đề 06 (Sync REST vs Async RabbitMQ)",
    description=(
        "Hệ thống Đào tạo (Academic): phát sinh yêu cầu tạo khoản học phí gửi sang Finance "
        "theo hai phương án đồng bộ (REST API) và bất đồng bộ (RabbitMQ Producer)."
    ),
    version="1.0.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(academic_router)


@app.get("/", include_in_schema=False)
def root():
    if (STATIC_DIR / "dashboard.html").exists():
        return RedirectResponse(url="/dashboard")
    return RedirectResponse(url="/docs")


@app.get("/dashboard", include_in_schema=False)
def dashboard():
    dashboard_file = STATIC_DIR / "dashboard.html"
    if dashboard_file.exists():
        return FileResponse(dashboard_file)
    return {"message": "Dashboard not installed yet. Visit /docs for Swagger UI."}


@app.get("/health", tags=["Health"])
def health():
    return {"service": "academic-service", "status": "UP", "timestamp": now_iso()}
