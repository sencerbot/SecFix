"""Orchestrator: extraction -> Bronze -> Silver -> Gold, with run tracking.

Each layer is independently runnable and records a layer_run row, so a
Silver failure never forces re-extraction and Bronze stays intact.
"""

from __future__ import annotations

import uuid
from pathlib import Path
from typing import Any

from metaflow.ai.ml_scoring import ensure_model, train_model
from metaflow.config.loader import load_config
from metaflow.core.logging import get_logger
from metaflow.database.engine import (
    create_db_engine,
    database_url_from_env,
    init_db,
    session_factory,
)
from metaflow.database.repositories import (
    counts,
    finish_pipeline_run,
    record_error,
    record_event,
    record_layer_run,
    register_configuration,
    start_pipeline_run,
    upsert_checkpoint,
)
from metaflow.extraction.connectors.local_file import LocalFileExtractor
from metaflow.extraction.manager import ExtractionManager
from metaflow.extraction.models import ExtractionRequest
from metaflow.extraction.simulate_sources import generate_sources
from metaflow.ingestion.engine import ingest_manifests
from metaflow.layers.gold import build_gold
from metaflow.layers.silver import build_silver
from metaflow.storage.local_storage import LocalStorage

logger = get_logger()
SOURCES = ("salesforce", "hubspot")


class MetaFlow:
    def __init__(
        self,
        root: str | Path = ".",
        config_dir: str | Path | None = None,
        database_url: str | None = None,
    ) -> None:
        self.root = Path(root)
        self.config = load_config(config_dir or self.root / "config")
        storage = self.config.framework.storage
        self.landing_root = self.root / storage.landing_path
        self.gold_root = self.root / storage.gold_path
        self.simulator_root = self.root / storage.source_simulator_path
        self.model_path = self.root / "data/storage/models/lead_scorer.pkl"
        url = database_url_from_env(database_url)
        if url.startswith("sqlite:///") and not url.startswith("sqlite:////"):
            # Anchor relative SQLite paths to the project root, not the CWD.
            relative = url.removeprefix("sqlite:///")
            if relative != ":memory:":
                url = f"sqlite:///{(self.root / relative).resolve()}"
        self.database_url = url
        self.engine = create_db_engine(url)
        init_db(self.engine)
        self.sessions = session_factory(self.engine)

    # -- individual layers --------------------------------------------------
    def extract(self, session: Any, run_id: str) -> dict[str, Any]:
        storage = LocalStorage(str(self.landing_root))
        manager = ExtractionManager(LocalFileExtractor(), storage)
        results: dict[str, Any] = {}
        for source in SOURCES:
            request = ExtractionRequest(
                source_name=source,
                entity_name="companies",
                source_path=self.simulator_root / source / "companies.jsonl",
            )
            manifest = manager.run(request)
            results[source] = {
                "batch_id": manifest.batch_id, "records": manifest.record_count,
                "checksum": manifest.checksum, "status": manifest.status,
            }
            upsert_checkpoint(session, source, "companies", "extraction",
                              manifest.batch_id, manifest.checksum)
        return results

    def run(self, layers: list[str] | None = None) -> dict[str, Any]:
        selected = layers or ["extraction", "bronze", "silver", "gold"]
        run_id = str(uuid.uuid4())
        summary: dict[str, Any] = {"run_id": run_id, "layers": {}}
        with self.sessions() as session:
            register_configuration(session, self.config)
            start_pipeline_run(session, run_id)
            record_event(session, run_id, "pipeline_started", "MetaFlow run started")
            try:
                entity = self.config.entities["companies"]
                if "extraction" in selected:
                    result = self.extract(session, run_id)
                    summary["layers"]["extraction"] = result
                    record_layer_run(session, run_id, "extraction", detail=result,
                                     records_out=sum(r["records"] for r in result.values()))
                if "bronze" in selected:
                    result = ingest_manifests(session, self.landing_root, run_id=run_id)
                    summary["layers"]["bronze"] = result
                    record_layer_run(session, run_id, "bronze", detail=result,
                                     records_in=result["manifests_seen"],
                                     records_out=result["bronze_records_added"])
                if "silver" in selected:
                    result = build_silver(session, entity)
                    summary["layers"]["silver"] = result
                    record_layer_run(session, run_id, "silver", detail=result,
                                     records_in=result["bronze_records"],
                                     records_out=result["entities_resolved"])
                    upsert_checkpoint(session, "all", "companies", "silver", run_id, None)
                if "gold" in selected:
                    result = build_gold(session, self.gold_root, self.model_path)
                    gold_summary = {k: v for k, v in result.items() if k != "rows"}
                    summary["layers"]["gold"] = gold_summary
                    summary["gold_rows"] = result["rows"]
                    record_layer_run(session, run_id, "gold", detail=gold_summary,
                                     records_out=result["gold_companies"])
                    upsert_checkpoint(session, "all", "companies", "gold", run_id, None)
                summary["counts"] = counts(session)
                finish_pipeline_run(session, run_id, "succeeded", summary["layers"])
                record_event(session, run_id, "pipeline_succeeded", "MetaFlow run succeeded")
            except Exception as exc:
                record_error(session, run_id, None, exc)
                finish_pipeline_run(session, run_id, "failed", summary["layers"], str(exc))
                logger.exception("pipeline failed")
                raise
        logger.info("pipeline succeeded run_id=%s counts=%s", run_id, summary.get("counts"))
        return summary

    def train_ml(self) -> dict[str, Any]:
        return train_model(self.model_path)

    def demo(self) -> dict[str, Any]:
        generate_sources(self.simulator_root)
        ensure_model(self.model_path)  # fresh clone: train synthetic model once
        return self.run()

    def status(self) -> dict[str, Any]:
        with self.sessions() as session:
            register_configuration(session, self.config)
            return {"database_url": self.database_url, "counts": counts(session)}
