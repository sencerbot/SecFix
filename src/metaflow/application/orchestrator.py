"""Application composition root for the MetaFlow data platform.

The orchestrator wires configuration, connectors, storage, ingestion, layer
transformations, and run tracking together. It deliberately contains workflow
coordination rather than the implementation of individual transformations.
"""

from __future__ import annotations

import uuid
from pathlib import Path
from typing import Any

from sqlalchemy.orm import Session

from metaflow.intelligence.ml_scoring import ensure_model, train_model
from metaflow.config.loader import LoadedConfig, load_config
from metaflow.config.models import EntityConfig
from metaflow.core.logging import get_logger
from metaflow.infrastructure.database.engine import (
    create_db_engine,
    database_url_from_env,
    init_db,
    session_factory,
)
from metaflow.infrastructure.database.repositories import (
    counts,
    finish_pipeline_run,
    record_error,
    record_event,
    record_layer_run,
    register_configuration,
    start_pipeline_run,
    upsert_checkpoint,
)
from metaflow.pipeline.extraction.connectors.local_file import LocalFileExtractor
from metaflow.pipeline.extraction.manager import ExtractionManager
from metaflow.pipeline.extraction.models import ExtractionRequest
from metaflow.pipeline.extraction.simulator import generate_sources
from metaflow.pipeline.layers.bronze import ingest_manifests
from metaflow.pipeline.layers.gold import build_gold
from metaflow.pipeline.layers.silver import build_silver
from metaflow.infrastructure.storage.local_storage import LocalStorage

logger = get_logger()
PIPELINE_LAYERS = ("extraction", "bronze", "silver", "gold")
# Silver and Gold currently have company-specific ORM models and transformations.
ENTITY_LAYER_SUPPORT = {"companies": {"silver", "gold"}}


class MetaFlow:
    """Build and run the configured MetaFlow pipeline."""

    def __init__(
        self,
        root: str | Path = ".",
        config_dir: str | Path | None = None,
        database_url: str | None = None,
    ) -> None:
        """Load configuration and initialise the database/session factory."""
        self.root = Path(root)
        self.config: LoadedConfig = load_config(config_dir or self.root / "config")
        storage = self.config.framework.storage
        self.landing_root = self.root / storage.landing_path
        self.gold_root = self.root / storage.gold_path
        self.simulator_root = self.root / storage.source_simulator_path
        self.model_path = self.root / "data/storage/models/lead_scorer.pkl"

        # Resolve relative SQLite paths against the project root, not the shell CWD.
        url = database_url_from_env(database_url)
        if url.startswith("sqlite:///") and not url.startswith("sqlite:////"):
            relative = url.removeprefix("sqlite:///")
            if relative != ":memory:":
                url = f"sqlite:///{(self.root / relative).resolve()}"
        self.database_url = url
        self.engine = create_db_engine(url)
        init_db(self.engine)
        self.sessions = session_factory(self.engine)

    @staticmethod
    def _layer_enabled(entity: EntityConfig, layer: str) -> bool:
        """Return an entity's configured layer switch (enabled by default)."""
        settings = entity.layers.get(layer)
        return settings.enabled if settings is not None else True

    def extract(self, session: Session, run_id: str, entity: EntityConfig) -> dict[str, Any]:
        """Extract every source declared for an entity into the shared landing zone.

        Local simulator files follow <source>/<entity>.jsonl beneath the
        configured source_simulator_path. A new source for an existing entity
        can therefore be added through its YAML source mapping and an input
        file, without editing this orchestration method.
        """
        storage = LocalStorage(str(self.landing_root))
        results: dict[str, Any] = {}
        for source_name in sorted(entity.sources):
            source_path = self.simulator_root / source_name / f"{entity.entity}.jsonl"
            request = ExtractionRequest(
                source_name=source_name,
                entity_name=entity.entity,
                source_path=source_path,
            )
            # The manager handles validation, checksum-based duplicate detection,
            # atomic file publication, and publishing the manifest last.
            manager = ExtractionManager(LocalFileExtractor(), storage)
            manifest = manager.run(request)
            results[source_name] = {
                "batch_id": manifest.batch_id,
                "records": manifest.record_count,
                "checksum": manifest.checksum,
                "status": manifest.status,
            }
            upsert_checkpoint(
                session,
                source_name,
                entity.entity,
                "extraction",
                manifest.batch_id,
                manifest.checksum,
            )
        return results

    def run(self, layers: list[str] | None = None) -> dict[str, Any]:
        """Run the selected, enabled layers in dependency order.

        Layer configuration is respected for every enabled registry entity.
        Bronze ingestion is shared across the eligible entities. Silver/Gold
        are guarded because their current transformations support companies only.
        """
        selected = list(layers) if layers is not None else list(PIPELINE_LAYERS)
        unknown = sorted(set(selected) - set(PIPELINE_LAYERS))
        if unknown:
            raise ValueError(f"Unknown pipeline layer(s): {', '.join(unknown)}")

        enabled_entities = self.config.enabled_entities()
        if not enabled_entities:
            raise ValueError("No enabled entities are registered in config/registry.yml")

        # Fail clearly instead of silently pretending an entity-specific model exists.
        unsupported = [
            f"{entity.entity}.{layer}"
            for entity in enabled_entities
            for layer in ("silver", "gold")
            if layer in selected
            and self._layer_enabled(entity, layer)
            and layer not in ENTITY_LAYER_SUPPORT.get(entity.entity, set())
        ]
        if unsupported:
            raise NotImplementedError(
                "No transformation handler is registered for: "
                + ", ".join(unsupported)
            )

        run_id = str(uuid.uuid4())
        summary: dict[str, Any] = {"run_id": run_id, "layers": {}}
        current_layer: str | None = None
        current_entity: str | None = None

        with self.sessions() as session:
            register_configuration(session, self.config)
            start_pipeline_run(session, run_id)
            record_event(session, run_id, "pipeline_started", "MetaFlow run started")
            try:
                # Extraction is source-driven by the entity YAML, not a fixed CRM tuple.
                extraction_entities = [
                    entity for entity in enabled_entities
                    if "extraction" in selected and self._layer_enabled(entity, "extraction")
                ]
                extraction_results: dict[str, Any] = {}
                for entity in extraction_entities:
                    current_layer, current_entity = "extraction", entity.entity
                    record_event(
                        session, run_id, "layer_started",
                        f"Starting extraction for {entity.entity}",
                        layer="extraction", detail={"entity": entity.entity},
                    )
                    extraction_results[entity.entity] = self.extract(session, run_id, entity)
                    result = extraction_results[entity.entity]
                    record_layer_run(
                        session,
                        run_id,
                        "extraction",
                        detail={"entity": entity.entity, "sources": result},
                        records_out=sum(item["records"] for item in result.values()),
                        entity_name=entity.entity,
                    )
                    record_event(
                        session, run_id, "layer_succeeded",
                        f"Extraction completed for {entity.entity}",
                        layer="extraction", detail={"entity": entity.entity},
                    )
                    current_layer = current_entity = None
                if extraction_results:
                    # Preserve the original one-entity response shape for CLI/users.
                    summary["layers"]["extraction"] = (
                        next(iter(extraction_results.values()))
                        if len(extraction_results) == 1
                        else extraction_results
                    )

                bronze_entities = [
                    entity.entity for entity in enabled_entities
                    if "bronze" in selected and self._layer_enabled(entity, "bronze")
                ]
                bronze_results: dict[str, Any] = {}
                for entity_name in bronze_entities:
                    current_layer, current_entity = "bronze", entity_name
                    record_event(
                        session, run_id, "layer_started",
                        f"Starting Bronze ingestion for {entity_name}",
                        layer="bronze", detail={"entity": entity_name},
                    )
                    result = ingest_manifests(
                        session,
                        self.landing_root,
                        run_id=run_id,
                        entity_names=[entity_name],
                    )
                    bronze_results[entity_name] = result
                    record_layer_run(
                        session,
                        run_id,
                        "bronze",
                        detail=result,
                        records_in=result["manifests_seen"],
                        records_out=result["bronze_records_added"],
                        entity_name=entity_name,
                    )
                    record_event(
                        session, run_id, "layer_succeeded",
                        f"Bronze ingestion completed for {entity_name}",
                        layer="bronze", detail=result,
                    )
                    current_layer = current_entity = None
                if bronze_results:
                    # Retain the historical flat response for the single-entity demo.
                    summary["layers"]["bronze"] = (
                        next(iter(bronze_results.values()))
                        if len(bronze_results) == 1
                        else bronze_results
                    )

                silver_entities = [
                    entity for entity in enabled_entities
                    if "silver" in selected and self._layer_enabled(entity, "silver")
                ]
                silver_results: dict[str, Any] = {}
                for entity in silver_entities:
                    current_layer, current_entity = "silver", entity.entity
                    record_event(
                        session, run_id, "layer_started",
                        f"Starting Silver transformation for {entity.entity}",
                        layer="silver", detail={"entity": entity.entity},
                    )
                    result = build_silver(session, entity)
                    silver_results[entity.entity] = result
                    record_layer_run(
                        session, run_id, "silver", detail=result,
                        records_in=result["bronze_records"],
                        records_out=result["entities_resolved"],
                        entity_name=entity.entity,
                    )
                    upsert_checkpoint(session, "all", entity.entity, "silver", run_id, None)
                    record_event(
                        session, run_id, "layer_succeeded",
                        f"Silver transformation completed for {entity.entity}",
                        layer="silver", detail=result,
                    )
                    current_layer = current_entity = None
                if silver_results:
                    summary["layers"]["silver"] = (
                        next(iter(silver_results.values()))
                        if len(silver_results) == 1
                        else silver_results
                    )

                gold_entities = [
                    entity for entity in enabled_entities
                    if "gold" in selected and self._layer_enabled(entity, "gold")
                ]
                for entity in gold_entities:
                    current_layer, current_entity = "gold", entity.entity
                    record_event(
                        session, run_id, "layer_started",
                        f"Starting Gold transformation for {entity.entity}",
                        layer="gold", detail={"entity": entity.entity},
                    )
                    result = build_gold(session, self.gold_root, self.model_path)
                    gold_summary = {key: value for key, value in result.items() if key != "rows"}
                    summary["layers"]["gold"] = gold_summary
                    summary["gold_rows"] = result["rows"]
                    record_layer_run(
                        session, run_id, "gold", detail=gold_summary,
                        records_out=result["gold_companies"], entity_name=entity.entity,
                    )
                    upsert_checkpoint(session, "all", entity.entity, "gold", run_id, None)
                    record_event(
                        session, run_id, "layer_succeeded",
                        f"Gold transformation completed for {entity.entity}",
                        layer="gold", detail=gold_summary,
                    )
                    current_layer = current_entity = None

                summary["counts"] = counts(session)
                finish_pipeline_run(session, run_id, "succeeded", summary["layers"])
                record_event(session, run_id, "pipeline_succeeded", "MetaFlow run succeeded")
            except Exception as exc:
                # Clear any failed SQLAlchemy transaction before recording the failure.
                # Otherwise, error logging itself can fail with PendingRollbackError.
                session.rollback()
                # Preserve both the pipeline-level failure and the layer context.
                if current_layer is not None:
                    record_layer_run(
                        session,
                        run_id,
                        current_layer,
                        status="failed",
                        detail={"entity": current_entity, "exception_type": type(exc).__name__},
                        error=str(exc),
                        entity_name=current_entity or "companies",
                    )
                    record_event(
                        session, run_id, "layer_failed", str(exc),
                        layer=current_layer,
                        detail={"entity": current_entity, "exception_type": type(exc).__name__},
                    )
                record_error(session, run_id, current_layer, exc)
                finish_pipeline_run(session, run_id, "failed", summary["layers"], str(exc))
                logger.exception("pipeline failed")
                raise

        logger.info("pipeline succeeded run_id=%s counts=%s", run_id, summary.get("counts"))
        return summary

    def train_ml(self) -> dict[str, Any]:
        """Train the synthetic-data lead-scoring model and persist its artifact."""
        return train_model(self.model_path)

    def demo(self) -> dict[str, Any]:
        """Generate bundled sample sources, ensure a model exists, and run all layers."""
        generate_sources(self.simulator_root)
        ensure_model(self.model_path)  # A fresh checkout can run without manual training.
        return self.run()

    def status(self) -> dict[str, Any]:
        """Return control-plane counts after registering the active configuration."""
        with self.sessions() as session:
            register_configuration(session, self.config)
            return {"database_url": self.database_url, "counts": counts(session)}
