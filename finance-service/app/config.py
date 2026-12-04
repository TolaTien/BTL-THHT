from datetime import datetime, timedelta, timezone
from pydantic_settings import BaseSettings, SettingsConfigDict

VN_TZ = timezone(timedelta(hours=7))


def now_vn() -> datetime:
    return datetime.now(VN_TZ)


def now_iso() -> str:
    return now_vn().isoformat(timespec="milliseconds")


def diff_ms(start_iso: str, end_iso: str) -> float:
    t1 = datetime.fromisoformat(start_iso)
    t2 = datetime.fromisoformat(end_iso)
    return round((t2 - t1).total_seconds() * 1000.0, 3)


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    FINANCE_DB_URL: str = (
        "mysql+pymysql://finance_user:finance_pass_demo@mysql:3306/finance_db"
    )

    RABBITMQ_HOST: str = "rabbitmq"
    RABBITMQ_PORT: int = 5672
    RABBITMQ_USER: str = "admin"
    RABBITMQ_PASS: str = "admin123"
    RABBITMQ_EXCHANGE: str = "tuition.exchange"
    RABBITMQ_QUEUE: str = "tuition.created.queue"
    RABBITMQ_ROUTING_KEY: str = "tuition.created"
    RABBITMQ_DLX: str = "tuition.dlx"
    RABBITMQ_DLQ: str = "tuition.dlq"
    RABBITMQ_DLQ_ROUTING_KEY: str = "tuition.dead"
    RABBITMQ_MAX_RETRIES: int = 3


settings = Settings()
