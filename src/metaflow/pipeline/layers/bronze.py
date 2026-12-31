"""Manifest-driven, source-agnostic ingestion into the append-only Bronze layer.

Extraction connectors publish a data file and its manifest. This module
validates the publication and writes raw JSON records to Bronze in bounded
batches. The database transaction is per file, so a failed load cannot leave
half of a file's rows committed.
"""

from __future__ import annotations

import hashlib
import json
import uuid
from collections.abc import Iterable
from pathlib import Path
from typing import Any

from sqlalchemy import insert, select
from sqlalchemy.orm import Session

from metaflow.infrastructure.database.models import (
    BronzeRecord,
    FileRegistry,
    QuarantineRecord,
    utcnow,
)
from metaflow.infrastructure.database.repositories import upsert_checkpoint
from metaflow.pipeline.extraction.manifests.models import FileManifest

DEFAULT_BATCH_SIZE = 1_000
MANIFEST_QUARANTINE_PREFIX = "invalid manifest:"


def discover_manifest_paths(landing_root: str | Path) -> list[Path]:
    """Return manifest paths in stable order, including unreadable manifests."""
    root = Path(landing_root)
    if not root.exists():
        return []
    return sorted(root.rglob("manifest.json"))


def discover_manifests(landing_root: str | Path) -> list[tuple[Path, FileManifest]]:
    """Return valid manifests; ingestion separately records invalid ones in quarantine."""
    found: list[tuple[Path, FileManifest]] = []
    for manifest_path in discover_manifest_paths(landing_root):
        try:
            manifest = FileManifest.model_validate(
                json.loads(manifest_path.read_text(encoding="utf-8"))
            )
        except Exception:  # noqa: BLE001 - caller-facing discovery remains tolerant
            continue
        found.append((manifest_path, manifest))
    return found


def _sha256(path: Path) -> str:
    """Calculate a file checksum without loading the complete file into memory."""
    digest = hashlib.sha256()
    with path.open("rb") as file_handle:
        for chunk in iter(lambda: file_handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _resolve_data_path(root: Path, manifest_path: Path, manifest: FileManifest) -> Path:
    """Resolve a manifest data URI and reject paths that escape the landing zone."""
    landing_root = root.resolve()
    requested = (root / manifest.file_uri).resolve()
    if not requested.is_relative_to(landing_root):
        raise ValueError("manifest file_uri escapes the landing root")
    if requested.is_file():
        return requested

    # Older manifests may contain a URI format relative to their own directory.
    fallback = (manifest_path.parent / manifest.file_name).resolve()
    if not fallback.is_relative_to(landing_root):
        raise ValueError("manifest file path escapes the landing root")
    return fallback


def _validate_jsonl(path: Path) -> tuple[int, str | None, str]:
    """Stream-validate every JSONL line and return (count, error, bad line)."""
    record_count = 0
    try:
        with path.open("r", encoding="utf-8") as file_handle:
            for line_number, line in enumerate(file_handle, start=1):
                if not line.strip():
                    continue
                try:
                    parsed = json.loads(line)
                    if not isinstance(parsed, dict):
                        raise ValueError("record is not a JSON object")
                except (json.JSONDecodeError, ValueError) as exc:
                    return (
                        record_count,
                        f"invalid JSONL at line {line_number}: {exc}",
                        line[:2_000],
                    )
                record_count += 1
    except (OSError, UnicodeError) as exc:
        return record_count, f"could not read JSONL file: {exc}", ""
    return record_count, None, ""


def _quarantine_invalid_manifest(
    session: Session, manifest_path: Path, error: Exception
) -> bool:
    """Record a broken manifest once; return True only for a newly quarantined one."""
    path_text = str(manifest_path.resolve())
    existing = session.scalar(
        select(QuarantineRecord).where(
            QuarantineRecord.source_name.is_(None),
            QuarantineRecord.entity_name.is_(None),
            QuarantineRecord.raw_text == path_text,
            QuarantineRecord.reason.like(f"{MANIFEST_QUARANTINE_PREFIX}%"),
        )
    )
    if existing is not None:
        return False
    session.add(
        QuarantineRecord(
            source_name=None,
            entity_name=None,
            reason=f"{MANIFEST_QUARANTINE_PREFIX} {error}",
            raw_text=path_text,
        )
    )
    session.commit()
    return True


def _quarantine_file(
    session: Session,
    registry: FileRegistry,
    *,
    reason: str,
    raw_text: str = "",
) -> None:
    """Persist file-level quarantine state and a corresponding audit record."""
    registry.ingestion_status = "quarantined"
    registry.error_message = reason
    registry.retry_count += 1
    session.add(
        QuarantineRecord(
            batch_id=registry.batch_id,
            source_name=registry.source_name,
            entity_name=registry.entity_name,
            reason=reason,
            raw_text=raw_text[:2_000],
        )
    )
    session.commit()


def _insert_jsonl_in_batches(
    session: Session,
    path: Path,
    manifest: FileManifest,
    batch_size: int,
) -> int:
    """Insert validated records in bounded executemany batches.

    The caller owns the surrounding transaction. Existing batch/line pairs
    are skipped defensively, while the unique constraint remains the final
    integrity guard.
    """
    added = 0
    buffered: list[dict[str, Any]] = []

    def flush_batch() -> None:
        """Insert one small batch, excluding line numbers already present."""
        nonlocal added
        if not buffered:
            return
        line_numbers = [row["line_number"] for row in buffered]
        existing_lines = set(
            session.scalars(
                select(BronzeRecord.line_number).where(
                    BronzeRecord.batch_id == manifest.batch_id,
                    BronzeRecord.line_number.in_(line_numbers),
                )
            ).all()
        )
        new_rows = [row for row in buffered if row["line_number"] not in existing_lines]
        if new_rows:
            session.execute(insert(BronzeRecord), new_rows)
            added += len(new_rows)
        buffered.clear()

    with path.open("r", encoding="utf-8") as file_handle:
        for line_number, line in enumerate(file_handle, start=1):
            if not line.strip():
                continue
            # A validation pass has already checked the whole file. Parsing
            # again here keeps memory bounded to one executemany batch.
            raw = json.loads(line)
            source_id = raw.get("Id") or raw.get("hs_object_id") or raw.get("id")
            buffered.append(
                {
                    "batch_id": manifest.batch_id,
                    "source_name": manifest.source_name,
                    "entity_name": manifest.entity_name,
                    "line_number": line_number,
                    "source_record_id": str(source_id) if source_id is not None else None,
                    "raw_json": raw,
                    "checksum": manifest.checksum,
                }
            )
            if len(buffered) >= batch_size:
                flush_batch()
    flush_batch()
    return added


def ingest_manifests(
    session: Session,
    landing_root: str | Path,
    *,
    run_id: str | None = None,
    entity_names: Iterable[str] | None = None,
    batch_size: int = DEFAULT_BATCH_SIZE,
) -> dict[str, Any]:
    """Validate and ingest not-yet-processed manifests using bounded memory.

    entity_names lets orchestration ingest only enabled registry entities.
    JSONL is read twice: first to validate the complete file before any Bronze
    inserts, then to insert bounded batches inside one database transaction.
    """
    if batch_size < 1:
        raise ValueError("batch_size must be at least 1")

    root = Path(landing_root)
    accepted_entities = set(entity_names) if entity_names is not None else None
    summary: dict[str, Any] = {
        "manifests_seen": 0,
        "manifests_quarantined": 0,
        "files_ingested": 0,
        "files_skipped_duplicate": 0,
        "files_quarantined": 0,
        "bronze_records_added": 0,
        "records_quarantined": 0,
    }

    # Parse manifests individually so one malformed manifest cannot hide
    # subsequent valid batches in the same landing zone.
    for manifest_path in discover_manifest_paths(root):
        try:
            manifest = FileManifest.model_validate(
                json.loads(manifest_path.read_text(encoding="utf-8"))
            )
        except Exception as exc:  # noqa: BLE001 - quarantine malformed metadata
            if _quarantine_invalid_manifest(session, manifest_path, exc):
                summary["manifests_quarantined"] += 1
            continue

        if accepted_entities is not None and manifest.entity_name not in accepted_entities:
            continue
        summary["manifests_seen"] += 1

        existing = session.scalar(
            select(FileRegistry).where(
                FileRegistry.source_name == manifest.source_name,
                FileRegistry.entity_name == manifest.entity_name,
                FileRegistry.checksum == manifest.checksum,
            )
        )
        if existing is not None and existing.ingestion_status == "ingested":
            summary["files_skipped_duplicate"] += 1
            continue

        try:
            data_path = _resolve_data_path(root, manifest_path, manifest)
        except ValueError as exc:
            data_path = root
            file_error = str(exc)
        else:
            file_error = ""
        if not file_error and not data_path.is_file():
            file_error = f"data file missing: {data_path}"
        if not file_error:
            try:
                if data_path.stat().st_size != manifest.file_size_bytes:
                    file_error = "file size mismatch between manifest and data file"
                elif _sha256(data_path) != manifest.checksum:
                    file_error = "checksum mismatch between manifest and data file"
            except OSError as exc:
                file_error = f"could not inspect data file: {exc}"

        record_count = 0
        bad_line = ""
        if not file_error:
            record_count, validation_error, bad_line = _validate_jsonl(data_path)
            if validation_error:
                file_error = validation_error
            elif record_count != manifest.record_count:
                file_error = (
                    f"record count mismatch: manifest={manifest.record_count} "
                    f"actual={record_count}"
                )

        registry = existing or FileRegistry(
            file_id=str(uuid.uuid4()),
            batch_id=manifest.batch_id,
            source_name=manifest.source_name,
            entity_name=manifest.entity_name,
            file_path=str(data_path),
            manifest_path=str(manifest_path),
            checksum=manifest.checksum,
            file_size=manifest.file_size_bytes,
            record_count=manifest.record_count,
            ingestion_status="discovered",
            retry_count=0,
        )
        if existing is None:
            session.add(registry)
        registry.file_path = str(data_path)
        registry.manifest_path = str(manifest_path)
        registry.ingestion_run_id = run_id

        if file_error:
            _quarantine_file(session, registry, reason=file_error, raw_text=bad_line)
            summary["files_quarantined"] += 1
            if bad_line:
                summary["records_quarantined"] += 1
            continue

        # All records were validated before this transaction writes the first
        # Bronze row. A database failure rolls back this file's inserts as a unit.
        try:
            added = _insert_jsonl_in_batches(session, data_path, manifest, batch_size)
            # Detect a source file changing between preflight validation and
            # the second streaming pass, before any rows become durable.
            if _sha256(data_path) != manifest.checksum:
                raise ValueError("data file changed while it was being ingested")
            registry.ingestion_status = "ingested"
            registry.error_message = None
            registry.processed_at = utcnow()
            # Commit the Bronze rows and FileRegistry status together as one file unit.
            session.commit()
        except Exception:
            # A failed batch must not poison the caller's session. The orchestrator
            # can then record a clean pipeline/layer failure in the same session.
            session.rollback()
            raise
        summary["files_ingested"] += 1
        summary["bronze_records_added"] += added
        upsert_checkpoint(
            session,
            manifest.source_name,
            manifest.entity_name,
            "bronze",
            manifest.batch_id,
            manifest.checksum,
        )

    return summary
