from pathlib import Path

import pytest
from pydantic import ValidationError

from metaflow.config.loader import load_config
from metaflow.config.models import EntityConfig

REPO_ROOT = Path(__file__).resolve().parents[2]


def test_real_config_loads_and_validates() -> None:
    config = load_config(REPO_ROOT / "config")
    assert config.framework.framework.name == "metaflow"
    assert [e.entity for e in config.enabled_entities()] == ["companies"]
    companies = config.entities["companies"]
    assert companies.scd.type == 2
    assert set(companies.sources) == {"salesforce", "hubspot"}
    assert len(config.config_hash) == 64


def test_invalid_scd_type_rejected() -> None:
    with pytest.raises(ValidationError):
        EntityConfig.model_validate({
            "entity": "x", "primary_key": "id",
            "columns": [{"name": "id", "type": "string"}],
            "sources": {"s": {"mappings": {"id": "Id"}}},
            "scd": {"type": 3, "tracked_columns": []},
        })


def test_unknown_mapping_target_rejected() -> None:
    with pytest.raises(ValidationError):
        EntityConfig.model_validate({
            "entity": "x", "primary_key": "id",
            "columns": [{"name": "id", "type": "string"}],
            "sources": {"s": {"mappings": {"nope": "Id"}}},
        })
