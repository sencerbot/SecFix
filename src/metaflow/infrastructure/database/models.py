"""SQLAlchemy models: PostgreSQL control plane, SQLite for zero-setup local runs.

PostgreSQL uses real schemas (metadata/control/monitoring/bronze/silver/gold).
SQLite has no schemas, so engine creation maps those schema names away; the
same models and code paths run in both places.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from sqlalchemy import JSON, Boolean, DateTime, Float, Integer, String, Text, UniqueConstraint
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


def utcnow() -> datetime:
    return datetime.now(UTC)


class Base(DeclarativeBase):
    pass


# --- metadata schema -------------------------------------------------------
class TableRegistry(Base):
    __tablename__ = "table_registry"
    __table_args__ = {"schema": "metadata"}
    id: Mapped[int] = mapped_column(primary_key=True)
    entity_name: Mapped[str] = mapped_column(String(128), unique=True, index=True)
    primary_key: Mapped[str] = mapped_column(String(128))
    schema_version: Mapped[str] = mapped_column(String(32))
    enabled: Mapped[bool] = mapped_column(Boolean, default=True)
    config_json: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


class SchemaRegistry(Base):
    __tablename__ = "schema_registry"
    __table_args__ = (UniqueConstraint("entity_name", "schema_version"), {"schema": "metadata"})
    id: Mapped[int] = mapped_column(primary_key=True)
    entity_name: Mapped[str] = mapped_column(String(128), index=True)
    schema_version: Mapped[str] = mapped_column(String(32))
    columns_json: Mapped[list[Any]] = mapped_column(JSON, default=list)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


class ConfigurationVersion(Base):
    __tablename__ = "configuration_versions"
    __table_args__ = {"schema": "metadata"}
    id: Mapped[int] = mapped_column(primary_key=True)
    config_hash: Mapped[str] = mapped_column(String(64), unique=True, index=True)
    environment: Mapped[str] = mapped_column(String(64), default="local")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


# --- control schema --------------------------------------------------------
class FileRegistry(Base):
    __tablename__ = "file_registry"
    __table_args__ = (
        UniqueConstraint("source_name", "entity_name", "checksum"),
        {"schema": "control"},
    )
    id: Mapped[int] = mapped_column(primary_key=True)
    file_id: Mapped[str] = mapped_column(String(64), unique=True, index=True)
    batch_id: Mapped[str] = mapped_column(String(64), index=True)
    source_name: Mapped[str] = mapped_column(String(128), index=True)
    entity_name: Mapped[str] = mapped_column(String(128), index=True)
    file_path: Mapped[str] = mapped_column(Text)
    manifest_path: Mapped[str] = mapped_column(Text, default="")
    checksum: Mapped[str] = mapped_column(String(64), index=True)
    file_size: Mapped[int] = mapped_column(Integer, default=0)
    record_count: Mapped[int] = mapped_column(Integer, default=0)
    discovered_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    ingestion_status: Mapped[str] = mapped_column(String(32), default="discovered", index=True)
    ingestion_run_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    processed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    retry_count: Mapped[int] = mapped_column(Integer, default=0)
    error_message: Mapped[str | None] = mapped_column(Text, nullable=True)


class PipelineCheckpoint(Base):
    __tablename__ = "pipeline_checkpoints"
    __table_args__ = (
        UniqueConstraint("source_name", "entity_name", "layer"),
        {"schema": "control"},
    )
    id: Mapped[int] = mapped_column(primary_key=True)
    source_name: Mapped[str] = mapped_column(String(128))
    entity_name: Mapped[str] = mapped_column(String(128))
    layer: Mapped[str] = mapped_column(String(32))
    last_batch_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    last_checksum: Mapped[str | None] = mapped_column(String(64), nullable=True)
    status: Mapped[str] = mapped_column(String(32), default="pending")
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


class PipelineRun(Base):
    __tablename__ = "pipeline_runs"
    __table_args__ = {"schema": "control"}
    id: Mapped[int] = mapped_column(primary_key=True)
    run_id: Mapped[str] = mapped_column(String(64), unique=True, index=True)
    status: Mapped[str] = mapped_column(String(32), default="running")
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    summary_json: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    error_message: Mapped[str | None] = mapped_column(Text, nullable=True)


class LayerRun(Base):
    __tablename__ = "layer_runs"
    __table_args__ = {"schema": "control"}
    id: Mapped[int] = mapped_column(primary_key=True)
    run_id: Mapped[str] = mapped_column(String(64), index=True)
    layer: Mapped[str] = mapped_column(String(32), index=True)
    entity_name: Mapped[str] = mapped_column(String(128), default="companies")
    status: Mapped[str] = mapped_column(String(32), default="running")
    records_in: Mapped[int] = mapped_column(Integer, default=0)
    records_out: Mapped[int] = mapped_column(Integer, default=0)
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    detail_json: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    error_message: Mapped[str | None] = mapped_column(Text, nullable=True)


# --- monitoring schema -----------------------------------------------------
class PipelineEvent(Base):
    __tablename__ = "pipeline_events"
    __table_args__ = {"schema": "monitoring"}
    id: Mapped[int] = mapped_column(primary_key=True)
    run_id: Mapped[str | None] = mapped_column(String(64), nullable=True, index=True)
    event_type: Mapped[str] = mapped_column(String(64), index=True)
    layer: Mapped[str | None] = mapped_column(String(32), nullable=True)
    message: Mapped[str] = mapped_column(Text)
    detail_json: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


class PipelineError(Base):
    __tablename__ = "pipeline_errors"
    __table_args__ = {"schema": "monitoring"}
    id: Mapped[int] = mapped_column(primary_key=True)
    run_id: Mapped[str | None] = mapped_column(String(64), nullable=True, index=True)
    layer: Mapped[str | None] = mapped_column(String(32), nullable=True)
    error_type: Mapped[str] = mapped_column(String(128))
    message: Mapped[str] = mapped_column(Text)
    detail_json: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


class RetryHistory(Base):
    __tablename__ = "retry_history"
    __table_args__ = {"schema": "monitoring"}
    id: Mapped[int] = mapped_column(primary_key=True)
    run_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    operation: Mapped[str] = mapped_column(String(128))
    attempt: Mapped[int] = mapped_column(Integer)
    status: Mapped[str] = mapped_column(String(32))
    message: Mapped[str] = mapped_column(Text, default="")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


# --- data schemas ----------------------------------------------------------
class BronzeRecord(Base):
    """Append-only raw record. Never updated after ingestion."""

    __tablename__ = "bronze_records"
    __table_args__ = (
        UniqueConstraint("batch_id", "line_number"),
        {"schema": "bronze"},
    )
    id: Mapped[int] = mapped_column(primary_key=True)
    batch_id: Mapped[str] = mapped_column(String(64), index=True)
    source_name: Mapped[str] = mapped_column(String(128), index=True)
    entity_name: Mapped[str] = mapped_column(String(128), index=True)
    line_number: Mapped[int] = mapped_column(Integer)
    source_record_id: Mapped[str | None] = mapped_column(String(128), nullable=True)
    raw_json: Mapped[dict[str, Any]] = mapped_column(JSON)
    checksum: Mapped[str] = mapped_column(String(64), index=True)
    ingested_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


class QuarantineRecord(Base):
    __tablename__ = "quarantine_records"
    __table_args__ = {"schema": "bronze"}
    id: Mapped[int] = mapped_column(primary_key=True)
    batch_id: Mapped[str | None] = mapped_column(String(64), nullable=True, index=True)
    source_name: Mapped[str | None] = mapped_column(String(128), nullable=True)
    entity_name: Mapped[str | None] = mapped_column(String(128), nullable=True)
    reason: Mapped[str] = mapped_column(Text)
    raw_text: Mapped[str] = mapped_column(Text, default="")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


class SilverCompany(Base):
    __tablename__ = "silver_companies"
    __table_args__ = {"schema": "silver"}
    id: Mapped[int] = mapped_column(primary_key=True)
    company_key: Mapped[str] = mapped_column(String(256), index=True)
    company_name: Mapped[str] = mapped_column(String(256))
    domain: Mapped[str | None] = mapped_column(String(256), nullable=True, index=True)
    country_code: Mapped[str | None] = mapped_column(String(8), nullable=True)
    employee_count: Mapped[int | None] = mapped_column(Integer, nullable=True)
    industry: Mapped[str | None] = mapped_column(String(128), nullable=True)
    signals_text: Mapped[str | None] = mapped_column(Text, nullable=True)
    source_name: Mapped[str] = mapped_column(String(128))
    source_record_ids_json: Mapped[list[Any]] = mapped_column(JSON, default=list)
    quality_flags_json: Mapped[list[Any]] = mapped_column(JSON, default=list)
    record_hash: Mapped[str] = mapped_column(String(64), index=True)
    effective_from: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    effective_to: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    is_current: Mapped[bool] = mapped_column(Boolean, default=True, index=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


class GoldCompany(Base):
    __tablename__ = "gold_companies"
    __table_args__ = {"schema": "gold"}
    id: Mapped[int] = mapped_column(primary_key=True)
    company_key: Mapped[str] = mapped_column(String(256), unique=True, index=True)
    company_name: Mapped[str] = mapped_column(String(256))
    domain: Mapped[str | None] = mapped_column(String(256), nullable=True)
    country_code: Mapped[str | None] = mapped_column(String(8), nullable=True)
    employee_count: Mapped[int | None] = mapped_column(Integer, nullable=True)
    industry: Mapped[str | None] = mapped_column(String(128), nullable=True)
    lead_score: Mapped[int] = mapped_column(Integer, default=0)
    ml_score: Mapped[int | None] = mapped_column(Integer, nullable=True)
    ml_probability: Mapped[float | None] = mapped_column(Float, nullable=True)
    ml_action: Mapped[str | None] = mapped_column(String(64), nullable=True)
    ml_method: Mapped[str | None] = mapped_column(String(256), nullable=True)
    ml_model_version: Mapped[str | None] = mapped_column(String(128), nullable=True)
    ml_top_features_json: Mapped[list[Any]] = mapped_column(JSON, default=list)
    ml_explanation: Mapped[str | None] = mapped_column(Text, nullable=True)
    signals_json: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    score_reasons_json: Mapped[list[Any]] = mapped_column(JSON, default=list)
    explanation: Mapped[str] = mapped_column(Text, default="")
    confidence: Mapped[float] = mapped_column(Float, default=0.0)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
