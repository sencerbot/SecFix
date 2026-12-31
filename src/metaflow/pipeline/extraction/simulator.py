"""Generate synthetic Salesforce/HubSpot company files.

Deterministic on purpose: same input every run, so checksums are stable and
duplicate detection / idempotency can be demonstrated. Data contains realistic
quality problems: cross-source duplicates, casing/whitespace, missing values,
inconsistent countries, employee strings/invalid values, different column
names and URL formats.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

BASE_TIME = "2026-12-20T09:00:00+00:00"
COMPANIES: list[dict[str, Any]] = [
    {"id": "C001", "name": "Acme GmbH", "domain": "acme.de", "country": "Germany",
     "employees": 200, "industry": "Software",
     "signals": "Hiring a CISO and compliance manager. "
     "Enterprise customers in banking ask for ISO 27001."},
    {"id": "C002", "name": "TechNova Solutions", "domain": "technova.com",
     "country": "United States", "employees": 500, "industry": "Technology",
     "signals": "Series B funding, expanding into Europe, hiring security engineer."},
    {"id": "C003", "name": "BlueSky Technologies", "domain": "bluesky.io",
     "country": "India", "employees": 120, "industry": "Software",
     "signals": "Growing product team."},
    {"id": "C004", "name": "DataSphere Ltd", "domain": "datasphere.co.uk",
     "country": "United Kingdom", "employees": 350, "industry": "Data",
     "signals": "SOC 2 mentioned in job posts. Sells to insurance enterprises."},
]


def _write_jsonl(path: Path, records: list[dict[str, Any]]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as fh:
        for record in records:
            fh.write(json.dumps(record) + "\n")
    return path


def salesforce_records() -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = [
        {"Id": c["id"], "Name": c["name"], "Website": f"https://www.{c['domain']}/",
         "BillingCountry": c["country"], "NumberOfEmployees": str(c["employees"]),
         "Industry": c["industry"], "Description": c["signals"],
         "LastModifiedDate": BASE_TIME}
        for c in COMPANIES
    ]
    records.extend([
        {"Id": "C001", "Name": " ACME GMBH ", "Website": "http://acme.de",
         "BillingCountry": "GERMANY", "NumberOfEmployees": "200", "Industry": "Software",
         "Description": COMPANIES[0]["signals"],
         "LastModifiedDate": "2026-12-24T09:00:00+00:00"},
        {"Id": "C005", "Name": "Future Systems", "Website": None, "BillingCountry": "DE",
         "NumberOfEmployees": "Unknown", "Industry": None,
         "Description": "Hiring compliance manager.",
         "LastModifiedDate": "2026-12-25T09:00:00+00:00"},
        {"Id": None, "Name": "Missing ID Company", "Website": "missingid.com",
         "BillingCountry": "India", "NumberOfEmployees": "100", "Industry": "Services",
         "Description": "", "LastModifiedDate": "2026-12-21T09:00:00+00:00"},
        {"Id": "C006", "Name": "  Quantum Labs  ", "Website": "https://www.quantum.io///",
         "BillingCountry": "US", "NumberOfEmployees": "200 employees", "Industry": "AI",
         "Description": "New office, hiring, enterprise pilots.",
         "LastModifiedDate": "2026-12-23T09:00:00+00:00"},
    ])
    return records


def hubspot_records() -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = [
        {"hs_object_id": c["id"], "name": c["name"].upper(), "domain": c["domain"],
         "country": c["country"], "numberofemployees": c["employees"],
         "industry": c["industry"], "description": c["signals"],
         "hs_lastmodifieddate": BASE_TIME}
        for c in COMPANIES
    ]
    records.extend([
        {"hs_object_id": "H001", "name": "Acme GmbH", "domain": "www.acme.de",
         "country": "DE", "numberofemployees": 250, "industry": "Software",
         "description": COMPANIES[0]["signals"],
         "hs_lastmodifieddate": "2026-12-25T09:00:00+00:00"},
        {"hs_object_id": "H002", "name": "TechNova Solutions ",
         "domain": "https://technova.com", "country": "USA",
         "numberofemployees": "500", "industry": "Technology",
         "description": COMPANIES[1]["signals"],
         "hs_lastmodifieddate": "2026-12-24T09:00:00+00:00"},
        {"hs_object_id": "H003", "name": "Unknown Corporation", "domain": None,
         "country": None, "numberofemployees": None, "industry": None,
         "description": None, "hs_lastmodifieddate": "2026-12-22T09:00:00+00:00"},
    ])
    return records


def generate_sources(output_root: str | Path = "data/source_simulator") -> dict[str, Path]:
    root = Path(output_root)
    return {
        "salesforce": _write_jsonl(root / "salesforce" / "companies.jsonl", salesforce_records()),
        "hubspot": _write_jsonl(root / "hubspot" / "companies.jsonl", hubspot_records()),
    }


if __name__ == "__main__":
    for source, path in generate_sources().items():
        print(f"{source}: {path}")
