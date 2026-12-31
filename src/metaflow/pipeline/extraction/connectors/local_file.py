from pathlib import Path

from metaflow.pipeline.extraction.base import BaseExtractor
from metaflow.pipeline.extraction.models import (
    ExtractionArtifact,
    ExtractionRequest,
)


class LocalFileExtractor(BaseExtractor):
    """Extractor that retrieves an existing local source file."""

    def extract(self, request: ExtractionRequest) -> ExtractionArtifact:
        source_path = request.source_path

        if not source_path.exists():
            raise FileNotFoundError(
                f"Source file does not exist: {source_path}"
            )

        if not source_path.is_file():
            raise ValueError(
                f"Source path is not a file: {source_path}"
            )

        expected_extension = f".{request.file_format}"

        if source_path.suffix.lower() != expected_extension:
            raise ValueError(
                f"Expected {expected_extension} file, "
                f"received {source_path.suffix}"
            )

        return ExtractionArtifact(
            source_name=request.source_name,
            entity_name=request.entity_name,
            staged_file=Path(source_path),
            file_format=request.file_format,
        )