"""Pydantic models for MetaFlow YAML configuration.

Configuration is validated before any pipeline work starts. A bad mapping,
unknown SCD type, or duplicate column should fail fast with a clear error,
not halfway through a Bronze load.
"""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator


class StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


class FrameworkSettings(StrictModel):
    name: str = "metaflow"
    version: str = "0.1.0"
    environment: str = "local"


class StorageSettings(StrictModel):
    provider: Literal["local"] = "local"
    landing_path: str = "data/landing"
    gold_path: str = "data/gold"
    quarantine_path: str = "data/quarantine"
    source_simulator_path: str = "data/source_simulator"


class IngestionSettings(StrictModel):
    format: Literal["jsonl"] = "jsonl"
    discovery_mode: Literal["manifest_scan"] = "manifest_scan"


class CheckpointSettings(StrictModel):
    enabled: bool = True


class RetrySettings(StrictModel):
    max_attempts: int = Field(default=3, ge=1, le=10)
    initial_backoff_seconds: float = Field(default=0.1, ge=0)
    backoff_multiplier: float = Field(default=2.0, ge=1)


class AuditSettings(StrictModel):
    enabled: bool = True
    structured_logging: bool = True


class FrameworkConfig(StrictModel):
    framework: FrameworkSettings = Field(default_factory=FrameworkSettings)
    storage: StorageSettings = Field(default_factory=StorageSettings)
    ingestion: IngestionSettings = Field(default_factory=IngestionSettings)
    checkpoint: CheckpointSettings = Field(default_factory=CheckpointSettings)
    retry: RetrySettings = Field(default_factory=RetrySettings)
    audit: AuditSettings = Field(default_factory=AuditSettings)


class RegistryEntry(StrictModel):
    name: str
    config: str
    enabled: bool = True


class RegistryConfig(StrictModel):
    entities: list[RegistryEntry]

    @model_validator(mode="after")
    def unique_entities(self) -> RegistryConfig:
        names = [e.name for e in self.entities]
        if len(names) != len(set(names)):
            raise ValueError("registry entity names must be unique")
        return self


class ColumnConfig(StrictModel):
    name: str
    type: Literal["string", "integer", "float", "boolean", "datetime", "date"]
    nullable: bool = True


class SourceConfig(StrictModel):
    priority: int = Field(default=100, ge=1)
    mappings: dict[str, str]

    @field_validator("mappings")
    @classmethod
    def mappings_not_empty(cls, value: dict[str, str]) -> dict[str, str]:
        if not value:
            raise ValueError("source mappings must not be empty")
        return value


class ScdConfig(StrictModel):
    type: Literal[1, 2] = 2
    tracked_columns: list[str] = Field(default_factory=list)
    effective_from: str = "effective_from"
    effective_to: str = "effective_to"
    is_current: str = "is_current"


class EntityAuditConfig(StrictModel):
    fields: list[str] = Field(default_factory=list)


class LayerConfig(StrictModel):
    enabled: bool = True
    mode: str = "default"


class EntityConfig(StrictModel):
    entity: str
    description: str = ""
    primary_key: str
    schema_version: str = "1.0"
    columns: list[ColumnConfig]
    sources: dict[str, SourceConfig]
    scd: ScdConfig = Field(default_factory=ScdConfig)
    audit: EntityAuditConfig = Field(default_factory=EntityAuditConfig)
    layers: dict[str, LayerConfig] = Field(default_factory=dict)

    @model_validator(mode="after")
    def validate_references(self) -> EntityConfig:
        column_names = [c.name for c in self.columns]
        if len(column_names) != len(set(column_names)):
            raise ValueError(f"{self.entity}: column names must be unique")
        if self.primary_key not in column_names:
            raise ValueError(f"{self.entity}: primary_key must be a declared column")
        unknown_tracked = set(self.scd.tracked_columns) - set(column_names)
        if unknown_tracked:
            raise ValueError(f"{self.entity}: unknown tracked columns {sorted(unknown_tracked)}")
        allowed_mapping_targets = set(column_names) | {"source_record_id"}
        for source_name, source in self.sources.items():
            unknown = set(source.mappings) - allowed_mapping_targets
            if unknown:
                raise ValueError(
                    f"{self.entity}/{source_name}: unknown mapping columns {sorted(unknown)}"
                )
        return self
