from datetime import datetime

from pydantic import BaseModel, ConfigDict, Field


class FileManifest(BaseModel):
    """Metadata describing a successfully published extraction batch."""

    model_config = ConfigDict(extra="forbid")

    batch_id: str
    source_name: str
    entity_name: str
    file_name: str
    file_uri: str
    file_format: str
    record_count: int = Field(ge=0)
    file_size_bytes: int = Field(ge=0)
    checksum: str
    extracted_at: datetime
    schema_version: str = "1.0"
    status: str = "published"