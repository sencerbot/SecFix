"""Repository helpers: all control-plane writes go through here."""

from __future__ import annotations

from typing import Any

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from metaflow.config.loader import LoadedConfig
from metaflow.infrastructure.database.models import (
    BronzeRecord,
    ConfigurationVersion,
    FileRegistry,
    GoldCompany,
    LayerRun,
    PipelineCheckpoint,
    PipelineError,
    PipelineEvent,
    PipelineRun,
    QuarantineRecord,
    SchemaRegistry,
    SilverCompany,
    TableRegistry,
    utcnow,
)


def register_configuration(session: Session, config: LoadedConfig) -> None:
    if not session.scalar(
        select(ConfigurationVersion).where(ConfigurationVersion.config_hash == config.config_hash)
    ):
        session.add(
            ConfigurationVersion(
                config_hash=config.config_hash,
                environment=config.framework.framework.environment,
            )
        )
    enabled = {e.name: e.enabled for e in config.registry.entities}
    for entity in config.entities.values():
        row = session.scalar(
            select(TableRegistry).where(TableRegistry.entity_name == entity.entity)
        )
        payload = entity.model_dump(mode="json")
        if row is None:
            session.add(
                TableRegistry(
                    entity_name=entity.entity,
                    primary_key=entity.primary_key,
                    schema_version=entity.schema_version,
                    enabled=enabled.get(entity.entity, True),
                    config_json=payload,
                )
            )
        else:
            row.primary_key = entity.primary_key
            row.schema_version = entity.schema_version
            row.enabled = enabled.get(entity.entity, True)
            row.config_json = payload
            row.updated_at = utcnow()
        if not session.scalar(
            select(SchemaRegistry).where(
                SchemaRegistry.entity_name == entity.entity,
                SchemaRegistry.schema_version == entity.schema_version,
            )
        ):
            session.add(
                SchemaRegistry(
                    entity_name=entity.entity,
                    schema_version=entity.schema_version,
                    columns_json=[c.model_dump() for c in entity.columns],
                )
            )
    session.commit()


def start_pipeline_run(session: Session, run_id: str) -> PipelineRun:
    run = PipelineRun(run_id=run_id, status="running")
    session.add(run)
    session.commit()
    return run


def finish_pipeline_run(
    session: Session, run_id: str, status: str, summary: dict[str, Any], error: str | None = None
) -> None:
    run = session.scalar(select(PipelineRun).where(PipelineRun.run_id == run_id))
    if run:
        run.status = status
        run.summary_json = summary
        run.error_message = error
        run.finished_at = utcnow()
        session.commit()


def record_layer_run(
    session: Session,
    run_id: str,
    layer: str,
    *,
    status: str = "succeeded",
    records_in: int = 0,
    records_out: int = 0,
    detail: dict[str, Any] | None = None,
    error: str | None = None,
    entity_name: str = "companies",
) -> None:
    session.add(
        LayerRun(
            run_id=run_id,
            layer=layer,
            entity_name=entity_name,
            status=status,
            records_in=records_in,
            records_out=records_out,
            detail_json=detail or {},
            error_message=error,
            finished_at=utcnow(),
        )
    )
    session.commit()


def record_event(
    session: Session, run_id: str | None, event_type: str, message: str,
    layer: str | None = None, detail: dict[str, Any] | None = None,
) -> None:
    session.add(
        PipelineEvent(
            run_id=run_id, event_type=event_type, layer=layer,
            message=message, detail_json=detail or {},
        )
    )
    session.commit()


def record_error(
    session: Session, run_id: str | None, layer: str | None, exc: Exception,
    detail: dict[str, Any] | None = None,
) -> None:
    session.add(
        PipelineError(
            run_id=run_id, layer=layer, error_type=type(exc).__name__,
            message=str(exc), detail_json=detail or {},
        )
    )
    session.commit()


def upsert_checkpoint(
    session: Session, source_name: str, entity_name: str, layer: str,
    batch_id: str | None, checksum: str | None, status: str = "succeeded",
) -> None:
    row = session.scalar(
        select(PipelineCheckpoint).where(
            PipelineCheckpoint.source_name == source_name,
            PipelineCheckpoint.entity_name == entity_name,
            PipelineCheckpoint.layer == layer,
        )
    )
    if row is None:
        session.add(
            PipelineCheckpoint(
                source_name=source_name, entity_name=entity_name, layer=layer,
                last_batch_id=batch_id, last_checksum=checksum, status=status,
            )
        )
    else:
        row.last_batch_id = batch_id
        row.last_checksum = checksum
        row.status = status
        row.updated_at = utcnow()
    session.commit()


def counts(session: Session) -> dict[str, int]:
    def count(model: Any, *where: Any) -> int:
        stmt = select(func.count()).select_from(model)
        for clause in where:
            stmt = stmt.where(clause)
        return int(session.scalar(stmt) or 0)

    return {
        "files_registered": count(FileRegistry),
        "files_ingested": count(FileRegistry, FileRegistry.ingestion_status == "ingested"),
        "files_quarantined": count(FileRegistry, FileRegistry.ingestion_status == "quarantined"),
        "bronze_records": count(BronzeRecord),
        "quarantine_records": count(QuarantineRecord),
        "silver_current": count(SilverCompany, SilverCompany.is_current.is_(True)),
        "silver_versions": count(SilverCompany),
        "gold_companies": count(GoldCompany),
        "pipeline_runs": count(PipelineRun),
    }
