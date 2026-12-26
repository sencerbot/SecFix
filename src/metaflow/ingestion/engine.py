"""Common ingestion engine: landing manifests -> append-only Bronze.

Source-agnostic by design. Extraction connectors only publish files plus a
manifest; this engine discovers manifests, registers files in the control
plane, verifies checksum/record count, and loads raw records into Bronze.
Idempotency key: (source, entity, checksum) in file_registry plus
(batch_id, line_number) in bronze_records.
"""

from __future__ import annotations

import hashlib
import json
import uuid
from pathlib import Path
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from metaflow.database.models import BronzeRecord, FileRegistry, QuarantineRecord, utcnow
from metaflow.database.repositories import upsert_checkpoint
from metaflow.extraction.manifests.models import FileManifest


def discover_manifests(landing_root: str | Path) -> list[tuple[Path, FileManifest]]:
    root = Path(landing_root)
    found: list[tuple[Path, FileManifest]] = []
    if not root.exists():
        return found
    for manifest_path in sorted(root.rglob("manifest.json")):
        try:
            manifest = FileManifest.model_validate(
                json.loads(manifest_path.read_text(encoding="utf-8"))
            )
        except Exception:  # noqa: BLE001 - handled as quarantine by caller if needed
            continue
        found.append((manifest_path, manifest))
    return found


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def ingest_manifests(
    session: Session,
    landing_root: str | Path,
    *,
    run_id: str | None = None,
) -> dict[str, Any]:
    """Ingest every not-yet-ingested manifest under the landing root."""
    root = Path(landing_root)
    summary: dict[str, Any] = {
        "manifests_seen": 0, "files_ingested": 0, "files_skipped_duplicate": 0,
        "files_quarantined": 0, "bronze_records_added": 0, "records_quarantined": 0,
    }
    for manifest_path, manifest in discover_manifests(root):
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

        data_path = root / manifest.file_uri
        if not data_path.is_file():
            # file_uri may be relative to landing root or beside the manifest.
            candidate = manifest_path.parent / manifest.file_name
            data_path = candidate if candidate.is_file() else data_path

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
        registry.ingestion_run_id = run_id

        reason: str | None = None
        records: list[tuple[int, dict[str, Any]]] = []
        if not data_path.is_file():
            reason = f"data file missing: {data_path}"
        elif _sha256(data_path) != manifest.checksum:
            reason = "checksum mismatch between manifest and data file"
        else:
            for line_number, line in enumerate(
                data_path.read_text(encoding="utf-8").splitlines(), start=1
            ):
                if not line.strip():
                    continue
                try:
                    parsed = json.loads(line)
                    if not isinstance(parsed, dict):
                        raise ValueError("record is not a JSON object")
                    records.append((line_number, parsed))
                except Exception as exc:  # noqa: BLE001
                    reason = f"invalid JSONL at line {line_number}: {exc}"
                    session.add(QuarantineRecord(
                        batch_id=manifest.batch_id, source_name=manifest.source_name,
                        entity_name=manifest.entity_name, reason=reason, raw_text=line[:2000],
                    ))
                    summary["records_quarantined"] += 1
                    break
            if reason is None and len(records) != manifest.record_count:
                reason = (
                    f"record count mismatch: manifest={manifest.record_count} "
                    f"actual={len(records)}"
                )

        if reason is not None:
            registry.ingestion_status = "quarantined"
            registry.error_message = reason
            registry.retry_count += 1
            summary["files_quarantined"] += 1
            session.commit()
            continue

        added = 0
        for line_number, raw in records:
            already = session.scalar(
                select(BronzeRecord).where(
                    BronzeRecord.batch_id == manifest.batch_id,
                    BronzeRecord.line_number == line_number,
                )
            )
            if already is not None:
                continue
            source_id = raw.get("Id") or raw.get("hs_object_id") or raw.get("id")
            session.add(BronzeRecord(
                batch_id=manifest.batch_id,
                source_name=manifest.source_name,
                entity_name=manifest.entity_name,
                line_number=line_number,
                source_record_id=str(source_id) if source_id is not None else None,
                raw_json=raw,
                checksum=manifest.checksum,
            ))
            added += 1
        registry.ingestion_status = "ingested"
        registry.error_message = None
        registry.processed_at = utcnow()
        summary["files_ingested"] += 1
        summary["bronze_records_added"] += added
        session.commit()
        upsert_checkpoint(
            session, manifest.source_name, manifest.entity_name, "bronze",
            manifest.batch_id, manifest.checksum,
        )
    return summary
