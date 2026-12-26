import hashlib
import json
from pathlib import Path

from sqlalchemy import func, select

from metaflow.database.models import BronzeRecord, FileRegistry, SilverCompany
from metaflow.extraction.connectors.local_file import LocalFileExtractor
from metaflow.extraction.manager import ExtractionManager
from metaflow.extraction.models import ExtractionRequest
from metaflow.extraction.simulate_sources import generate_sources
from metaflow.ingestion.engine import ingest_manifests
from metaflow.orchestrator import MetaFlow
from metaflow.storage.local_storage import LocalStorage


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
