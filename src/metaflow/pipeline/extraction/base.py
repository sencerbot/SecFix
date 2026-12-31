from abc import ABC, abstractmethod

from metaflow.pipeline.extraction.models import (
    ExtractionArtifact,
    ExtractionRequest,
)


class BaseExtractor(ABC):
    """Contract that every source extractor must implement."""

    @abstractmethod
    def extract(
        self,
        request: ExtractionRequest,
    ) -> ExtractionArtifact:
        """Retrieve source data and return an extraction artifact."""
        raise NotImplementedError