from sqlalchemy import Boolean, Column, Enum, Float, Integer, Numeric, String, Text

from app.database.connection import Base


class TuitionBill(Base):
    __tablename__ = "tuition_bills"

    bill_id = Column(Integer, primary_key=True, autoincrement=True)
    event_id = Column(String(64), nullable=False, unique=True, index=True)
    student_id = Column(String(20), nullable=False, index=True)
    semester = Column(String(20), nullable=False)
    amount = Column(Numeric(15, 2), nullable=False)
    currency = Column(String(10), nullable=False, default="VND")
    source_mode = Column(Enum("REST", "RABBITMQ", name="source_mode_enum"), nullable=False)
    status = Column(String(30), nullable=False, default="UNPAID")
    created_at = Column(String(40), nullable=False)
    received_at = Column(String(40), nullable=False)
    processed_at = Column(String(40), nullable=False)
    processing_ms = Column(Float, nullable=True)


class ProcessedEvent(Base):
    __tablename__ = "processed_events"

    event_id = Column(String(64), primary_key=True)
    source_mode = Column(Enum("REST", "RABBITMQ", name="proc_source_mode_enum"), nullable=False)
    received_at = Column(String(40), nullable=False)
    processed_at = Column(String(40), nullable=False)
    result = Column(String(32), nullable=False)
    duplicate_hits = Column(Integer, nullable=False, default=0)
    details = Column(Text, nullable=True)


class DeadLetterLog(Base):
    __tablename__ = "dead_letter_logs"

    id = Column(Integer, primary_key=True, autoincrement=True)
    event_id = Column(String(64), nullable=True)
    raw_payload = Column(Text, nullable=False)
    reason = Column(Text, nullable=False)
    received_at = Column(String(40), nullable=False)
    routed_to_dlq = Column(Boolean, nullable=False, default=True)
