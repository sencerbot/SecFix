from dataclasses import dataclass
from pathlib import Path
from typing import Literal


@dataclass(frozen=True)
class ExtractionRequest:
    source_name: str
    entity_name: str
    source_path: Path
    file_format: Literal["jsonl"] = "jsonl"


@dataclass(frozen=True)
class ExtractionArtifact:
    source_name: str
    entity_name: str
    staged_file: Path
    file_format: str