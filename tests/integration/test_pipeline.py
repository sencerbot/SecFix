"""Integration tests for extraction, ingestion, resolution, and orchestration."""

import hashlib
import json
from pathlib import Path

import yaml
from sqlalchemy import func, select

from metaflow.application.orchestrator import MetaFlow
from metaflow.infrastructure.database.models import (
    BronzeRecord,
    FileRegistry,
    LayerRun,
    QuarantineRecord,
    SilverCompany,
)
from metaflow.infrastructure.storage.local_storage import LocalStorage
from metaflow.pipeline.extraction.connectors.local_file import LocalFileExtractor
from metaflow.pipeline.extraction.manager import ExtractionManager
from metaflow.pipeline.extraction.models import ExtractionRequest
from metaflow.pipeline.extraction.simulator import generate_sources
from metaflow.pipeline.layers.bronze import ingest_manifests
from metaflow.pipeline.layers.silver import build_silver


def test_manifest_checksum_and_duplicate_extraction(project_root: Path) -> None:
    paths = generate_sources(project_root / "data/source_simulator")
    assert len(paths["salesforce"].read_text().splitlines()) == 8
    assert len(paths["hubspot"].read_text().splitlines()) == 7
    manager = ExtractionManager(
        LocalFileExtractor(), LocalStorage(str(project_root / "data/landing"))
    )
    request = ExtractionRequest("salesforce", "companies", paths["salesforce"])
    first = manager.run(request)
    expected = hashlib.sha256(paths["salesforce"].read_bytes()).hexdigest()
    assert first.checksum == expected
    assert first.record_count == 8
    second = manager.run(request)
    assert second.status == "duplicate"
    assert second.batch_id == first.batch_id


def test_invalid_jsonl_quarantined(project_root: Path) -> None:
    flow = MetaFlow(root=project_root)
    landing = project_root / "data/landing/bad/companies/2026/01/01/batch-1"
    landing.mkdir(parents=True)
    data = landing / "data.jsonl"
    data.write_text('{"ok": 1}\nnot-json\n', encoding="utf-8")
    manifest = {
        "batch_id": "batch-1", "source_name": "bad", "entity_name": "companies",
        "file_name": "data.jsonl",
        "file_uri": "bad/companies/2026/01/01/batch-1/data.jsonl",
        "file_format": "jsonl", "record_count": 2,
        "file_size_bytes": data.stat().st_size,
        "checksum": hashlib.sha256(data.read_bytes()).hexdigest(),
        "extracted_at": "2026-01-01T00:00:00+00:00",
        "schema_version": "1.0", "status": "published",
    }
    (landing / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    with flow.sessions() as session:
        summary = ingest_manifests(session, project_root / "data/landing")
        assert summary["files_quarantined"] == 1
        registry = session.scalar(select(FileRegistry))
        assert registry is not None and registry.ingestion_status == "quarantined"
        assert session.scalar(select(func.count()).select_from(BronzeRecord)) == 0


def test_malformed_manifest_is_quarantined_once(project_root: Path) -> None:
    flow = MetaFlow(root=project_root)
    manifest = project_root / "data/landing/broken/manifest.json"
    manifest.parent.mkdir(parents=True)
    manifest.write_text("{not valid json", encoding="utf-8")

    with flow.sessions() as session:
        first = ingest_manifests(session, project_root / "data/landing")
        second = ingest_manifests(session, project_root / "data/landing")

        assert first["manifests_quarantined"] == 1
        assert second["manifests_quarantined"] == 0
        assert session.scalar(
            select(func.count()).select_from(QuarantineRecord).where(
                QuarantineRecord.reason.like("invalid manifest:%")
            )
        ) == 1


def test_orchestrator_discovers_sources_from_entity_config(project_root: Path) -> None:
    """Adding a configured local source requires a file, not an orchestrator edit."""
    source_root = project_root / "data/source_simulator"
    generate_sources(source_root)
    custom_file = source_root / "custom_crm/companies.jsonl"
    custom_file.parent.mkdir(parents=True)
    custom_file.write_text(
        json.dumps({"record_id": "X1", "company": "Configured Source Ltd"}) + "\n",
        encoding="utf-8",
    )

    config_file = project_root / "config/tables/companies.yml"
    entity_config = yaml.safe_load(config_file.read_text(encoding="utf-8"))
    entity_config["sources"]["custom_crm"] = {
        "priority": 3,
        "mappings": {"source_record_id": "record_id", "company_name": "company"},
    }
    config_file.write_text(yaml.safe_dump(entity_config, sort_keys=False), encoding="utf-8")

    flow = MetaFlow(root=project_root)
    with flow.sessions() as session:
        result = flow.extract(session, "test-run", flow.config.entities["companies"])

    assert set(result) == {"custom_crm", "hubspot", "salesforce"}
    assert result["custom_crm"]["records"] == 1


def test_disabled_silver_and_gold_layers_are_not_executed(project_root: Path) -> None:
    """Entity layer switches are operational rather than decorative configuration."""
    generate_sources(project_root / "data/source_simulator")
    config_file = project_root / "config/tables/companies.yml"
    entity_config = yaml.safe_load(config_file.read_text(encoding="utf-8"))
    entity_config["layers"]["silver"]["enabled"] = False
    entity_config["layers"]["gold"]["enabled"] = False
    config_file.write_text(yaml.safe_dump(entity_config, sort_keys=False), encoding="utf-8")

    summary = MetaFlow(root=project_root).run()

    assert "extraction" in summary["layers"]
    assert "bronze" in summary["layers"]
    assert "silver" not in summary["layers"]
    assert "gold" not in summary["layers"]
    assert summary["counts"]["bronze_records"] == 15


def test_name_only_record_is_bridged_when_one_domain_becomes_known(project_root: Path) -> None:
    """A late domain value can merge a previously name-keyed Silver identity safely."""
    flow = MetaFlow(root=project_root)
    entity = flow.config.entities["companies"]

    with flow.sessions() as session:
        # First batch has no domain, so Silver initially uses a normalised-name key.
        session.add(
            BronzeRecord(
                batch_id="name-only-batch",
                source_name="salesforce",
                entity_name="companies",
                line_number=1,
                source_record_id="SF-1",
                raw_json={
                    "Id": "SF-1",
                    "Name": "Acme GmbH",
                    "Website": None,
                    "BillingCountry": "Germany",
                    "NumberOfEmployees": "200",
                    "Industry": "Software",
                    "Description": "Hiring a CISO",
                },
                checksum="a" * 64,
            )
        )
        session.commit()
        build_silver(session, entity)
        name_row = session.scalar(
            select(SilverCompany).where(SilverCompany.is_current.is_(True))
        )
        assert name_row is not None and name_row.company_key == "name:acme"

        # A later source record supplies the domain for the same unambiguous name.
        session.add(
            BronzeRecord(
                batch_id="domain-known-batch",
                source_name="hubspot",
                entity_name="companies",
                line_number=1,
                source_record_id="HS-1",
                raw_json={
                    "hs_object_id": "HS-1",
                    "name": "Acme GmbH",
                    "domain": "acme.de",
                    "country": "DE",
                    "numberofemployees": 250,
                    "industry": "Software",
                    "description": "Hiring a CISO",
                },
                checksum="b" * 64,
            )
        )
        session.commit()
        summary = build_silver(session, entity)

        current_rows = session.scalars(
            select(SilverCompany).where(SilverCompany.is_current.is_(True))
        ).all()
        assert summary["identity_merges"] == 1
        assert len(current_rows) == 1
        assert current_rows[0].company_key == "domain:acme.de"
        assert current_rows[0].employee_count == 250


def test_layer_failure_is_recorded_with_layer_context(
    project_root: Path, monkeypatch
) -> None:
    """A transformation failure creates both a failed LayerRun and a pipeline error."""
    from metaflow.application import orchestrator

    generate_sources(project_root / "data/source_simulator")
    flow = MetaFlow(root=project_root)

    def fail_silver(*args, **kwargs):
        raise RuntimeError("simulated Silver failure")

    monkeypatch.setattr(orchestrator, "build_silver", fail_silver)
    try:
        flow.run()
    except RuntimeError as exc:
        assert "simulated Silver failure" in str(exc)
    else:
        raise AssertionError("Expected the deliberately failing Silver layer to raise")

    with flow.sessions() as session:
        failed = session.scalar(
            select(LayerRun).where(LayerRun.layer == "silver", LayerRun.status == "failed")
        )
        assert failed is not None
        assert failed.error_message == "simulated Silver failure"


def test_entity_resolution_and_scd2(project_root: Path) -> None:
    flow = MetaFlow(root=project_root)
    summary = flow.demo()
    assert summary["counts"]["bronze_records"] == 15
    assert summary["counts"]["silver_current"] == 8
    with flow.sessions() as session:
        acme = session.scalar(select(SilverCompany).where(
            SilverCompany.company_key == "domain:acme.de",
            SilverCompany.is_current.is_(True),
        ))
        assert acme is not None
        # HubSpot's newer 250-employee record wins the golden record.
        assert acme.employee_count == 250
        assert set(json.loads(json.dumps(acme.source_record_ids_json))) >= {"C001", "H001"}

    # Change the source: Acme grows. New checksum -> new batch -> SCD2 version.
    sf_path = project_root / "data/source_simulator/salesforce/companies.jsonl"
    records = [json.loads(line) for line in sf_path.read_text().splitlines()]
    for record in records:
        if record.get("Id") == "C001":
            record["NumberOfEmployees"] = "900"
            record["LastModifiedDate"] = "2026-12-27T09:00:00+00:00"
    sf_path.write_text("".join(json.dumps(r) + "\n" for r in records), encoding="utf-8")
    flow2 = MetaFlow(root=project_root)
    summary2 = flow2.run()
    assert summary2["layers"]["silver"]["new_versions"] >= 1
    with flow2.sessions() as session:
        versions = session.scalars(select(SilverCompany).where(
            SilverCompany.company_key == "domain:acme.de"
        )).all()
        assert len(versions) == 2
        assert sum(1 for v in versions if v.is_current) == 1
        current = [v for v in versions if v.is_current][0]
        assert current.employee_count == 900
        closed = [v for v in versions if not v.is_current][0]
        assert closed.effective_to is not None


def test_unchanged_silver_refreshes_source_lineage(project_root: Path) -> None:
    """A second CRM with identical attributes still contributes source provenance."""
    flow = MetaFlow(root=project_root)
    entity = flow.config.entities["companies"]

    with flow.sessions() as session:
        session.add(
            BronzeRecord(
                batch_id="salesforce-lineage",
                source_name="salesforce",
                entity_name="companies",
                line_number=1,
                source_record_id="SF-ACME",
                raw_json={
                    "Id": "SF-ACME",
                    "Name": "Acme GmbH",
                    "Website": "https://acme.de",
                    "BillingCountry": "Germany",
                    "NumberOfEmployees": "200",
                    "Industry": "Software",
                    "Description": "Hiring a CISO",
                },
                checksum="c" * 64,
            )
        )
        session.commit()
        build_silver(session, entity)

        session.add(
            BronzeRecord(
                batch_id="hubspot-lineage",
                source_name="hubspot",
                entity_name="companies",
                line_number=1,
                source_record_id="HS-ACME",
                raw_json={
                    "hs_object_id": "HS-ACME",
                    "name": "Acme GmbH",
                    "domain": "acme.de",
                    "country": "DE",
                    "numberofemployees": 200,
                    "industry": "Software",
                    "description": "Hiring a CISO",
                },
                checksum="d" * 64,
            )
        )
        session.commit()
        summary = build_silver(session, entity)

        current = session.scalar(
            select(SilverCompany).where(
                SilverCompany.company_key == "domain:acme.de",
                SilverCompany.is_current.is_(True),
            )
        )
        assert summary["unchanged"] == 1
        assert current is not None
        assert current.source_name == "hubspot,salesforce"
        assert set(current.source_record_ids_json) == {"SF-ACME", "HS-ACME"}
