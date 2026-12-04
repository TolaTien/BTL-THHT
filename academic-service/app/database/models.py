from sqlalchemy import Column, Integer, String, Numeric, ForeignKey, Enum, JSON, Float, Text
from sqlalchemy.orm import relationship
from app.database.connection import Base


class Student(Base):
    __tablename__ = "students"

    student_id = Column(String(20), primary_key=True, index=True)
    full_name = Column(String(100), nullable=False)
    major = Column(String(100), nullable=False, default="Cong nghe thong tin")
    created_at = Column(String(40), nullable=False)

    enrollments = relationship("Enrollment", back_populates="student")


class Enrollment(Base):
    __tablename__ = "enrollments"

    enrollment_id = Column(Integer, primary_key=True, autoincrement=True)
    student_id = Column(String(20), ForeignKey("students.student_id"), nullable=False)
    semester = Column(String(20), nullable=False)
    credits = Column(Integer, nullable=False)
    tuition_per_credit = Column(Numeric(15, 2), nullable=False, default=500000.00)

    student = relationship("Student", back_populates="enrollments")


class OutgoingEvent(Base):
    __tablename__ = "outgoing_events"

    id = Column(Integer, primary_key=True, autoincrement=True)
    event_id = Column(String(64), nullable=False, index=True)
    integration_mode = Column(Enum("REST", "RABBITMQ", name="integration_mode_enum"), nullable=False)
    payload = Column(JSON, nullable=False)
    created_at = Column(String(40), nullable=False)
    sent_at = Column(String(40), nullable=True)
    broker_confirmed_at = Column(String(40), nullable=True)
    response_at = Column(String(40), nullable=True)
    duration_ms = Column(Float, nullable=True)
    http_status = Column(Integer, nullable=True)
    send_status = Column(String(32), nullable=False)
    error_message = Column(Text, nullable=True)
