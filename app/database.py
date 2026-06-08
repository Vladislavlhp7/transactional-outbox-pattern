"""
Database models for the Outbox Pattern.
"""

# pylint: disable=missing-class-docstring,missing-function-docstring,invalid-name,too-few-public-methods
import uuid
from datetime import datetime, timezone
import os
from sqlalchemy import String, JSON, DateTime, create_engine, Index
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, sessionmaker

# Local default points to 5433 to avoid conflicts with native postgres
DATABASE_URL = os.environ.get("DATABASE_URL", "postgresql://user:password@localhost:5433/outbox_db")

engine = create_engine(DATABASE_URL)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)


class Base(DeclarativeBase):
    pass


class Outbox(Base):
    __tablename__ = "outbox"

    id: Mapped[uuid.UUID] = mapped_column(primary_key=True, default=uuid.uuid4)
    topic: Mapped[str] = mapped_column(String(255), nullable=False)
    aggregate_type: Mapped[str] = mapped_column(String(255))
    aggregate_id: Mapped[str] = mapped_column(String(255))
    type: Mapped[str] = mapped_column(String(255))
    payload: Mapped[dict] = mapped_column(JSON)
    processed: Mapped[bool] = mapped_column(default=False)
    created_at: Mapped[datetime] = mapped_column(DateTime, default=lambda: datetime.now(timezone.utc))


class MonitorEventsRaw(Base):
    __tablename__ = "monitor_events_raw"
    __table_args__ = (
        Index("idx_monitor_events_correlation", "correlation_id", "event_type", "function_name"),
    )

    id: Mapped[uuid.UUID] = mapped_column(primary_key=True, default=uuid.uuid4)
    correlation_id: Mapped[str] = mapped_column(String(255), nullable=False)
    function_name: Mapped[str] = mapped_column(String(255), nullable=False)
    event_type: Mapped[str] = mapped_column(String(50), nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime, default=lambda: datetime.now(timezone.utc))


class DependencyRequirement(Base):
    __tablename__ = "dependency_requirements"
    __table_args__ = (Index("idx_dependency_req_function", "required_function"),)

    dependent_function: Mapped[str] = mapped_column(String(255), primary_key=True)
    required_function: Mapped[str] = mapped_column(String(255), primary_key=True)
    trigger_topic: Mapped[str] = mapped_column(String(255), nullable=False)


class DeadLetterQueue(Base):
    __tablename__ = "dead_letter_queue"
    id: Mapped[uuid.UUID] = mapped_column(primary_key=True, default=uuid.uuid4)
    topic: Mapped[str] = mapped_column(String, nullable=False)
    raw_payload: Mapped[str] = mapped_column(String, nullable=False)
    error_reason: Mapped[str] = mapped_column(String, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime, default=lambda: datetime.now(timezone.utc))
    resolved: Mapped[bool] = mapped_column(default=False)


def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()
