from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from metaflow.extraction.base import BaseExtractor
from metaflow.extraction.manifests.builder import ManifestBuilder
from metaflow.extraction.manifests.models import FileManifest
from metaflow.extraction.models import ExtractionRequest
from metaflow.storage.base import BaseStorage


class ExtractionManager:
    """Coordinates extraction, validation and atomic file publication."""

    def __init__(
        self,
        extractor: BaseExtractor,
        storage: BaseStorage,
    ) -> None:
        self.extractor = extractor
        self.storage = storage
        self.manifest_builder = ManifestBuilder()

    def run(self, request: ExtractionRequest) -> FileManifest:
        artifact = self.extractor.extract(request)

        batch_id = str(uuid4())
        extracted_at = datetime.now(timezone.utc)

        date_path = extracted_at.strftime("%Y/%m/%d")

        relative_directory = (
            f"{request.source_name}/"
            f"{request.entity_name}/"
            f"{date_path}/"
            f"{batch_id}"
        )

        data_path = f"{relative_directory}/data.jsonl"
        manifest_path = f"{relative_directory}/manifest.json"

        # Validate and inspect before publishing anything.
        metadata = self.manifest_builder.build(artifact.staged_file)

        # Publish the data first.
        published_uri = self.storage.publish_file(
            artifact.staged_file,
            data_path,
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

        # Manifest is published last and acts as the completion marker.
        self.storage.publish_json(
            manifest.model_dump(mode="json"),
            manifest_path,
        )

        return manifest