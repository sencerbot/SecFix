"""Load and validate MetaFlow YAML configuration from a config directory."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

from metaflow.config.models import EntityConfig, FrameworkConfig, RegistryConfig


@dataclass(frozen=True)
class LoadedConfig:
    config_dir: Path
    framework: FrameworkConfig
    registry: RegistryConfig
    entities: dict[str, EntityConfig]
    config_hash: str

    def enabled_entities(self) -> list[EntityConfig]:
        enabled = {e.name for e in self.registry.entities if e.enabled}
        return [self.entities[name] for name in sorted(enabled) if name in self.entities]


def _read_yaml(path: Path) -> dict[str, Any]:
    if not path.is_file():
        raise FileNotFoundError(f"Config file not found: {path}")
    data = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    if not isinstance(data, dict):
        raise ValueError(f"Config file must contain a YAML mapping: {path}")
    return data


def load_config(config_dir: str | Path = "config") -> LoadedConfig:
    """Load framework.yml, registry.yml and every registered entity config."""
    root = Path(config_dir)
    framework = FrameworkConfig.model_validate(_read_yaml(root / "framework.yml"))
    registry = RegistryConfig.model_validate(_read_yaml(root / "registry.yml"))
    entities: dict[str, EntityConfig] = {}
    for entry in registry.entities:
        entity = EntityConfig.model_validate(_read_yaml(root / entry.config))
        if entity.entity != entry.name:
            raise ValueError(
                f"Registry name {entry.name!r} does not match entity {entity.entity!r}"
            )
        entities[entry.name] = entity
    canonical = json.dumps(
        {
            "framework": framework.model_dump(mode="json"),
            "registry": registry.model_dump(mode="json"),
            "entities": {k: v.model_dump(mode="json") for k, v in sorted(entities.items())},
        },
        sort_keys=True,
    )
    return LoadedConfig(
        config_dir=root,
        framework=framework,
        registry=registry,
        entities=entities,
        config_hash=hashlib.sha256(canonical.encode()).hexdigest(),
    )
