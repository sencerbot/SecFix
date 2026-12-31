import json
from pathlib import Path

from metaflow.application.orchestrator import MetaFlow


def test_full_demo_rerun_is_idempotent(project_root: Path) -> None:
    first = MetaFlow(root=project_root).demo()
    assert first["counts"]["bronze_records"] == 15
    assert first["counts"]["silver_current"] == 8
    assert first["counts"]["gold_companies"] == 8
    assert first["layers"]["bronze"]["bronze_records_added"] == 15

    second = MetaFlow(root=project_root).demo()
    # Nothing duplicates on rerun: extraction, ingestion and Silver all no-op.
    assert second["layers"]["extraction"]["salesforce"]["status"] == "duplicate"
    assert second["layers"]["bronze"]["bronze_records_added"] == 0
    assert second["layers"]["bronze"]["files_skipped_duplicate"] == 2
    assert second["layers"]["silver"]["inserted"] == 0
    assert second["layers"]["silver"]["new_versions"] == 0
    assert second["counts"]["bronze_records"] == 15
    assert second["counts"]["silver_versions"] == 8
    assert second["counts"]["gold_companies"] == 8

    gold_file = project_root / "data/gold/companies.jsonl"
    rows = [json.loads(line) for line in gold_file.read_text().splitlines()]
    assert len(rows) == 8
    assert rows[0]["ml_score"] >= rows[-1]["ml_score"]
    for row in rows:
        assert row["ml_score"] is not None and 0 <= row["ml_score"] <= 100
        assert row["ml_action"] in {"Call today", "Nurture", "Skip for now"}
        assert row["ml_model_version"]
        assert "synthetic" in row["ml_method"]
    acme = [r for r in rows if r["domain"] == "acme.de"][0]
    assert acme["lead_score"] >= 70
    assert "Call today" in acme["explanation"]
