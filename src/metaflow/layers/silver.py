"""Silver layer: standardisation, entity resolution, golden record, SCD.

Every Bronze company record is mapped through the YAML source mappings,
standardised, grouped by entity key (domain first, normalised name as
fallback), and reduced to one golden record. The golden record is compared
by deterministic hash against the current Silver row:

- same hash  -> no-op (idempotent rerun)
- changed    -> SCD2 closes the old version and inserts a new current row,
                or SCD1 updates in place when config says type 1.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections import defaultdict
from datetime import UTC, datetime
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from metaflow.config.models import EntityConfig
from metaflow.database.models import BronzeRecord, SilverCompany, utcnow

COUNTRY_CODES = {
    "germany": "DE", "de": "DE", "deutschland": "DE",
    "united states": "US", "usa": "US", "us": "US", "united states of america": "US",
    "united kingdom": "GB", "uk": "GB", "gb": "GB", "great britain": "GB",
    "india": "IN", "in": "IN", "netherlands": "NL", "nl": "NL",
    "france": "FR", "fr": "FR", "switzerland": "CH", "ch": "CH",
    "austria": "AT", "at": "AT",
}
LEGAL_SUFFIXES = r"\b(gmbh|inc|ltd|llc|pvt|private|limited|co|company|bv|b\.v\.)\b"


def normalise_domain(value: Any) -> str | None:
    if not value or not isinstance(value, str):
        return None
    v = value.strip().lower()
    v = re.sub(r"^https?://", "", v)
    v = re.sub(r"^www\.", "", v)
    v = v.split("/")[0].strip()
    return v or None


def normalise_company_name(value: Any) -> str:
    v = re.sub(r"[^a-z0-9 ]", " ", str(value or "").lower())
    v = re.sub(LEGAL_SUFFIXES, "", v)
    return re.sub(r"\s+", " ", v).strip()


def display_company_name(value: Any) -> str:
    """Clean display name: collapse whitespace, title-case shouty CRM values."""
    name = re.sub(r"\s+", " ", str(value or "")).strip()
    if name.isupper():
        name = name.title()
        # Restore common legal suffix casing lost by title().
        name = re.sub(r"\bGmbh\b", "GmbH", name)
        name = re.sub(r"\bLtd\b", "Ltd", name)
    return name


def parse_employee_count(value: Any) -> tuple[int | None, str | None]:
    if value is None or value == "":
        return None, "missing_employee_count"
    if isinstance(value, bool):
        return None, "invalid_employee_count"
    if isinstance(value, int):
        return value, None
    match = re.search(r"\d[\d,]*", str(value))
    if not match:
        return None, "invalid_employee_count"
    return int(match.group(0).replace(",", "")), None


def standardise_country(value: Any) -> tuple[str | None, str | None]:
    if not value:
        return None, "missing_country"
    code = COUNTRY_CODES.get(str(value).strip().lower())
    return (code, None) if code else (None, "unknown_country")


def canonicalise_record(
    raw: dict[str, Any], source_name: str, entity: EntityConfig
) -> dict[str, Any] | None:
    """Map one raw Bronze record to canonical fields, or None if unusable."""
    source = entity.sources.get(source_name)
    if source is None:
        return None
    mapped: dict[str, Any] = {}
    for canonical, source_field in source.mappings.items():
        mapped[canonical] = raw.get(source_field)
    name = display_company_name(mapped.get("company_name"))
    if not name:
        return None
    domain = normalise_domain(mapped.get("domain"))
    employees, employee_flag = parse_employee_count(mapped.get("employee_count"))
    country, country_flag = standardise_country(mapped.get("country_code"))
    flags = [f for f in (employee_flag, country_flag) if f]
    if not domain:
        flags.append("missing_domain")
    if not mapped.get("source_record_id"):
        flags.append("missing_source_record_id")
    company_key = f"domain:{domain}" if domain else f"name:{normalise_company_name(name)}"
    updated = mapped.get("source_updated_at")
    return {
        "company_key": company_key,
        "company_name": name,
        "domain": domain,
        "country_code": country,
        "employee_count": employees,
        "industry": (str(mapped["industry"]).strip() if mapped.get("industry") else None),
        "signals_text": (
            str(mapped["signals_text"]).strip() if mapped.get("signals_text") else None
        ),
        "source_name": source_name,
        "source_priority": source.priority,
        "source_record_id": (
            str(mapped["source_record_id"]) if mapped.get("source_record_id") else None
        ),
        "source_updated_at": str(updated) if updated else "",
        "quality_flags": flags,
    }


def _richness(record: dict[str, Any]) -> tuple[int, str, int]:
    filled = sum(
        1 for field in ("domain", "country_code", "employee_count", "industry", "signals_text")
        if record.get(field) not in (None, "")
    )
    # Richer first, then most recently updated, then source priority.
    return (filled, record.get("source_updated_at") or "", -record.get("source_priority", 100))


def golden_record(records: list[dict[str, Any]]) -> dict[str, Any]:
    """Pick the richest record and backfill missing fields from the rest."""
    ordered = sorted(records, key=_richness, reverse=True)
    golden = dict(ordered[0])
    for other in ordered[1:]:
        for field in ("domain", "country_code", "employee_count", "industry", "signals_text"):
            if golden.get(field) in (None, "") and other.get(field) not in (None, ""):
                golden[field] = other[field]
    golden["source_record_ids"] = sorted(
        {r["source_record_id"] for r in records if r.get("source_record_id")}
    )
    golden["sources"] = sorted({r["source_name"] for r in records})
    flags = sorted({flag for r in records for flag in r.get("quality_flags", [])})
    # Flags fixed by backfill should not stick to the golden record.
    if golden.get("employee_count") is not None:
        flags = [f for f in flags if "employee_count" not in f]
    if golden.get("country_code"):
        flags = [f for f in flags if "country" not in f]
    if golden.get("domain"):
        flags = [f for f in flags if f != "missing_domain"]
    golden["quality_flags"] = flags
    return golden


def record_hash(golden: dict[str, Any], tracked_columns: list[str]) -> str:
    canonical = {column: golden.get(column) for column in tracked_columns}
    return hashlib.sha256(
        json.dumps(canonical, sort_keys=True, default=str).encode()
    ).hexdigest()


def build_silver(session: Session, entity: EntityConfig) -> dict[str, Any]:
    bronze = session.scalars(
        select(BronzeRecord).where(BronzeRecord.entity_name == entity.entity)
    ).all()
    groups: dict[str, list[dict[str, Any]]] = defaultdict(list)
    rejected = 0
    for row in bronze:
        canonical = canonicalise_record(row.raw_json, row.source_name, entity)
        if canonical is None:
            rejected += 1
            continue
        groups[canonical["company_key"]].append(canonical)

    summary: dict[str, Any] = {
        "bronze_records": len(bronze), "rejected": rejected,
        "entities_resolved": len(groups), "inserted": 0,
        "new_versions": 0, "updated_scd1": 0, "unchanged": 0,
    }
    now = datetime.now(UTC)
    for company_key, records in sorted(groups.items()):
        golden = golden_record(records)
        digest = record_hash(golden, entity.scd.tracked_columns)
        current = session.scalar(
            select(SilverCompany).where(
                SilverCompany.company_key == company_key,
                SilverCompany.is_current.is_(True),
            )
        )
        values = {
            "company_key": company_key,
            "company_name": golden["company_name"],
            "domain": golden.get("domain"),
            "country_code": golden.get("country_code"),
            "employee_count": golden.get("employee_count"),
            "industry": golden.get("industry"),
            "signals_text": golden.get("signals_text"),
            "source_name": ",".join(golden["sources"]),
            "source_record_ids_json": golden["source_record_ids"],
            "quality_flags_json": golden["quality_flags"],
            "record_hash": digest,
        }
        if current is None:
            session.add(SilverCompany(**values, effective_from=now, is_current=True))
            summary["inserted"] += 1
        elif current.record_hash == digest:
            summary["unchanged"] += 1
        elif entity.scd.type == 1:
            for field, value in values.items():
                setattr(current, field, value)
            current.updated_at = utcnow()
            summary["updated_scd1"] += 1
        else:
            current.is_current = False
            current.effective_to = now
            current.updated_at = utcnow()
            session.flush()
            session.add(SilverCompany(**values, effective_from=now, is_current=True))
            summary["new_versions"] += 1
    session.commit()
    return summary
