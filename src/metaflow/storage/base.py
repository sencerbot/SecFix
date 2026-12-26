
from abc import ABC, abstractmethod
from pathlib import Path
from typing import Any


class BaseStorage(ABC):

    @abstractmethod
    def publish_file(
        self,
        source: Path,
        destination: str,
    ) -> str:
        """Publish a local file to storage and return its URI."""
        raise NotImplementedError

    @abstractmethod
    def publish_json(
        self,
        data: dict[str, Any],
        destination: str,
    ) -> str:
        """Atomically publish a JSON metadata file."""
        raise NotImplementedError

    @abstractmethod
    def read_file(self, path: str) -> bytes:
        """Read file contents."""
        raise NotImplementedError

    @abstractmethod
    def exists(self, path: str) -> bool:
        """Check whether an object exists."""
        raise NotImplementedError

    @abstractmethod
    def list_files(self, prefix: str) -> list[str]:
        """List objects under a storage prefix."""
        raise NotImplementedError