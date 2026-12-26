import hashlib
import json
from pathlib import Path
from typing import Any


class ManifestBuilder:
    """Validates extracted JSONL files and calculates file metadata."""

    def calculate_checksum(self, path: Path) -> str:
        sha256 = hashlib.sha256()

        with path.open("rb") as file:
            for chunk in iter(lambda: file.read(1024 * 1024), b""):
                sha256.update(chunk)

        return sha256.hexdigest()

    def inspect_jsonl(self, path: Path) -> int:
        record_count = 0

        with path.open("r", encoding="utf-8") as file:
            for line_number, line in enumerate(file, start=1):
                if not line.strip():
                    continue

                try:
                    record: Any = json.loads(line)
                except json.JSONDecodeError as exc:
                    raise ValueError(
                        f"Invalid JSON at line {line_number} in {path}: {exc}"
                    ) from exc

                if not isinstance(record, dict):
                    raise ValueError(
                        f"Expected a JSON object at line {line_number}, "
                        f"received {type(record).__name__}"
                    )

                record_count += 1

        return record_count

    def build(self, path: Path) -> dict[str, Any]:
        if not path.exists() or not path.is_file():
            raise FileNotFoundError(f"Extracted file not found: {path}")

        return {
            "checksum": self.calculate_checksum(path),
            "record_count": self.inspect_jsonl(path),
            "file_size_bytes": path.stat().st_size,
        }