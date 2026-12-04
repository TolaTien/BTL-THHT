from typing import Any, Optional
from pydantic import BaseModel, Field


class TuitionEventPayload(BaseModel):
    event_id: str
    event_type: str = "tuition.created"
    student_id: str
    semester: str
    amount: float
    currency: str = "VND"
    created_at: str


class TuitionRequestIn(BaseModel):
    student_id: str = Field(default="SV001", description="Mã sinh viên (vd: SV001)")
    semester: str = Field(default="2026-1", description="Học kỳ (vd: 2026-1)")
    amount: Optional[float] = Field(
        default=5000000,
        description="Số tiền học phí. Nếu để trống sẽ tự tính theo số tín chỉ trong academic_db.enrollments",
    )
    currency: str = Field(default="VND", description="Đơn vị tiền tệ")
    event_id: Optional[str] = Field(
        default=None,
        description="Mã sự kiện tùy chọn (truyền trùng event_id cũ để kiểm thử TC06 - Duplicate)",
    )
    skip_academic_validation: bool = Field(
        default=False,
        description="Bật true khi muốn gửi dữ liệu lỗi (student_id rỗng hoặc amount <= 0) sang Finance để kiểm thử TC07",
    )
    simulate_crash_before_ack: bool = Field(
        default=False,
        description="Chỉ dùng cho luồng Async (TC08): mô phỏng Consumer ghi DB xong nhưng crash trước khi gửi ACK để RabbitMQ redeliver",
    )


class BenchmarkRequest(BaseModel):
    count: int = Field(
        default=20,
        ge=1,
        le=100,
        description="Số lượng yêu cầu mỗi phương án (khuyến nghị 20-30 theo mục 8.2)",
    )
    student_id: str = Field(default="SV001")
    semester: str = Field(default="2026-1")
    amount: float = Field(default=5000000)


class IntegrationResultOut(BaseModel):
    event_id: str
    integration_mode: str
    send_status: str
    http_status: Optional[int] = None
    created_at: str
    sent_at: Optional[str] = None
    broker_confirmed_at: Optional[str] = None
    response_at: Optional[str] = None
    duration_ms: Optional[float] = None
    payload: dict[str, Any]
    finance_response: Optional[dict[str, Any]] = None
    message: str
    error_message: Optional[str] = None
