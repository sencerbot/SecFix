"""Extraction coordination: validate, publish data, publish manifest last.

Duplicate handling: if the landing zone already contains a manifest for the
same source/entity with the same SHA-256 checksum, extraction is a no-op and
the existing manifest is returned with status ``duplicate``. Re-running the
pipeline therefore never creates a second copy of identical source data.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from uuid import uuid4

from metaflow.pipeline.extraction.base import BaseExtractor
from metaflow.pipeline.extraction.manifests.builder import ManifestBuilder
from metaflow.pipeline.extraction.manifests.models import FileManifest
from metaflow.pipeline.extraction.models import ExtractionRequest
from metaflow.infrastructure.storage.base import BaseStorage


class ExtractionManager:
    """Coordinates extraction, validation and atomic file publication."""

    def __init__(self, extractor: BaseExtractor, storage: BaseStorage) -> None:
        self.extractor = extractor
        self.storage = storage
        self.manifest_builder = ManifestBuilder()

    def find_existing(
        self, source_name: str, entity_name: str, checksum: str
    ) -> FileManifest | None:
        prefix = f"{source_name}/{entity_name}"
        for key in self.storage.list_files(prefix):
            if not key.endswith("manifest.json"):
                continue
            try:
                manifest = FileManifest.model_validate(
                    json.loads(self.storage.read_file(key).decode("utf-8"))
                )
            except Exception:  # noqa: BLE001 - a corrupt manifest is not a duplicate
                continue
            if manifest.checksum == checksum:
                return manifest
        return None

    def run(self, request: ExtractionRequest) -> FileManifest:
        artifact = self.extractor.extract(request)
        # Validate and inspect before publishing anything.
        metadata = self.manifest_builder.build(artifact.staged_file)

        existing = self.find_existing(
            request.source_name, request.entity_name, metadata["checksum"]
        )
        if existing is not None:
            return existing.model_copy(update={"status": "duplicate"})

        batch_id = str(uuid4())
        extracted_at = datetime.now(UTC)
        relative_directory = (
            f"{request.source_name}/{request.entity_name}/"
            f"{extracted_at.strftime('%Y/%m/%d')}/{batch_id}"
        )
        # Publish the data first; the manifest is the completion marker.
        published_uri = self.storage.publish_file(
            artifact.staged_file, f"{relative_directory}/data.jsonl"
        )
        manifest = FileManifest(
            batch_id=batch_id,
            source_name=request.source_name,
            entity_name=request.entity_name,
            file_name="data.jsonl",
            file_uri=published_uri,
            file_format=artifact.file_format,
            record_count=metadata["record_count"],
            file_size_bytes=metadata["file_size_bytes"],
            checksum=metadata["checksum"],
            extracted_at=extracted_at,
        )
        self.storage.publish_json(
            manifest.model_dump(mode="json"), f"{relative_directory}/manifest.json"
        )
        return manifest
