"""Silver transformations: canonicalisation, identity resolution, and SCD history.

Bronze rows remain immutable. This module maps source-specific fields into the
entity contract, standardises values, resolves records by exact domain/name
keys, constructs a golden record, and uses a deterministic hash to decide
whether the current Silver version should change.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections import defaultdict
from datetime import UTC, datetime
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from metaflow.config.models import EntityConfig
from metaflow.infrastructure.database.models import BronzeRecord, SilverCompany, utcnow

COUNTRY_CODES = {
    "germany": "DE", "de": "DE", "deutschland": "DE",
    "united states": "US", "usa": "US", "us": "US", "united states of america": "US",
    "united kingdom": "GB", "uk": "GB", "gb": "GB", "great britain": "GB",
    "india": "IN", "in": "IN", "netherlands": "NL", "nl": "NL",
    "france": "FR", "fr": "FR", "switzerland": "CH", "ch": "CH",
    "austria": "AT", "at": "AT",
}
LEGAL_SUFFIXES = r"\b(gmbh|inc|ltd|llc|pvt|private|limited|co|company|bv|b\.v\.)\b"
BRONZE_FETCH_SIZE = 500


def normalise_domain(value: Any) -> str | None:
    """Remove URL scheme, www prefix, path, casing, and surrounding whitespace."""
    if not value or not isinstance(value, str):
        return None
    value = value.strip().lower()
    value = re.sub(r"^https?://", "", value)
    value = re.sub(r"^www\.", "", value)
    value = value.split("/")[0].strip()
    return value or None


def normalise_company_name(value: Any) -> str:
    """Create an exact-match company-name key with punctuation/legal suffix removed."""
    value = re.sub(r"[^a-z0-9 ]", " ", str(value or "").lower())
    value = re.sub(LEGAL_SUFFIXES, "", value)
    return re.sub(r"\s+", " ", value).strip()


def display_company_name(value: Any) -> str:
    """Clean a display name without changing the case of already mixed-case names."""
    name = re.sub(r"\s+", " ", str(value or "")).strip()
    if name.isupper():
        name = name.title()
        # Restore common legal suffix casing lost by title().
        name = re.sub(r"\bGmbh\b", "GmbH", name)
        name = re.sub(r"\bLtd\b", "Ltd", name)
    return name


def parse_employee_count(value: Any) -> tuple[int | None, str | None]:
    """Parse an employee count and flag values that cannot be interpreted safely.

    Reject ranges, decimals, and magnitude words instead of silently converting
    them into misleading first-number values (for example, 1.5 million).
    """
    if value is None or value == "":
        return None, "missing_employee_count"
    if isinstance(value, bool):
        return None, "invalid_employee_count"
    if isinstance(value, int):
        return (value, None) if value >= 0 else (None, "invalid_employee_count")
    if isinstance(value, float):
        if value.is_integer() and value >= 0:
            return int(value), None
        return None, "invalid_employee_count"

    text = str(value).strip().lower()
    if not re.fullmatch(r"\d[\d,]*(?:\s+employees?)?", text):
        return None, "invalid_employee_count"
    digits = text.split()[0].replace(",", "")
    try:
        return int(digits), None
    except ValueError:
        return None, "invalid_employee_count"


def standardise_country(value: Any) -> tuple[str | None, str | None]:
    """Map supported country names/aliases to ISO-style two-letter codes."""
    if not value:
        return None, "missing_country"
    code = COUNTRY_CODES.get(str(value).strip().lower())
    return (code, None) if code else (None, "unknown_country")


def canonicalise_record(
    raw: dict[str, Any], source_name: str, entity: EntityConfig
) -> dict[str, Any] | None:
    """Map one raw source row into canonical entity fields using YAML mappings."""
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
    flags = [flag for flag in (employee_flag, country_flag) if flag]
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
        "industry": str(mapped["industry"]).strip() if mapped.get("industry") else None,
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
    """Rank golden-record candidates by completeness, recency, then source priority."""
    filled = sum(
        1
        for field in ("domain", "country_code", "employee_count", "industry", "signals_text")
        if record.get(field) not in (None, "")
    )
    return (
        filled,
        record.get("source_updated_at") or "",
        -record.get("source_priority", 100),
    )


def golden_record(records: list[dict[str, Any]]) -> dict[str, Any]:
    """Select the richest candidate and backfill its missing attributes from peers."""
    ordered = sorted(records, key=_richness, reverse=True)
    golden = dict(ordered[0])
    for other in ordered[1:]:
        for field in ("domain", "country_code", "employee_count", "industry", "signals_text"):
            if golden.get(field) in (None, "") and other.get(field) not in (None, ""):
                golden[field] = other[field]

    golden["source_record_ids"] = sorted(
        {record["source_record_id"] for record in records if record.get("source_record_id")}
    )
    golden["sources"] = sorted({record["source_name"] for record in records})
    flags = sorted(
        {flag for record in records for flag in record.get("quality_flags", [])}
    )
    # A flag should disappear when another source successfully backfills that field.
    if golden.get("employee_count") is not None:
        flags = [flag for flag in flags if "employee_count" not in flag]
    if golden.get("country_code"):
        flags = [flag for flag in flags if "country" not in flag]
    if golden.get("domain"):
        flags = [flag for flag in flags if flag != "missing_domain"]
    golden["quality_flags"] = flags
    return golden


def record_hash(golden: dict[str, Any], tracked_columns: list[str]) -> str:
    """Hash only configured business columns, so untracked changes do not version data."""
    canonical = {column: golden.get(column) for column in tracked_columns}
    return hashlib.sha256(
        json.dumps(canonical, sort_keys=True, default=str).encode()
    ).hexdigest()


def _bronze_rows(session: Session, entity_name: str):
    """Stream source name and raw payload pairs from Bronze in stable fetch batches."""
    statement = (
        select(BronzeRecord.source_name, BronzeRecord.raw_json)
        .where(BronzeRecord.entity_name == entity_name)
        .order_by(BronzeRecord.id)
        .execution_options(yield_per=BRONZE_FETCH_SIZE)
    )
    return session.execute(statement)


def build_silver(session: Session, entity: EntityConfig) -> dict[str, Any]:
    """Build current Silver entities, bridging unambiguous name-only identities.

    Bronze is scanned twice using fetch-batched results: first to learn which
    normalised names map to a unique domain, then to assemble canonical groups.
    Golden groups are still held in memory, so this is not a distributed engine.
    """
    bronze_count = int(
        session.scalar(
            select(func.count())
            .select_from(BronzeRecord)
            .where(BronzeRecord.entity_name == entity.entity)
        )
        or 0
    )

    # Only names tied to one domain are safe candidates for identity bridging.
    name_to_domain_keys: dict[str, set[str]] = defaultdict(set)
    for source_name, raw in _bronze_rows(session, entity.entity):
        canonical = canonicalise_record(raw, source_name, entity)
        if canonical is None or not canonical.get("domain"):
            continue
        name_key = normalise_company_name(canonical["company_name"])
        name_to_domain_keys[name_key].add(canonical["company_key"])

    groups: dict[str, list[dict[str, Any]]] = defaultdict(list)
    rejected = 0
    for source_name, raw in _bronze_rows(session, entity.entity):
        canonical = canonicalise_record(raw, source_name, entity)
        if canonical is None:
            rejected += 1
            continue
        if not canonical.get("domain"):
            # If this name matches multiple domains, keep it separate rather than
            # guessing which real-world company the row represents.
            matching_domains = name_to_domain_keys.get(
                normalise_company_name(canonical["company_name"]), set()
            )
            if len(matching_domains) == 1:
                canonical["company_key"] = next(iter(matching_domains))
        groups[canonical["company_key"]].append(canonical)

    summary: dict[str, Any] = {
        "bronze_records": bronze_count,
        "rejected": rejected,
        "entities_resolved": len(groups),
        "inserted": 0,
        "new_versions": 0,
        "updated_scd1": 0,
        "unchanged": 0,
        "identity_merges": 0,
    }
    now = datetime.now(UTC)

    # Retire a previous name-key Silver row only when the accumulated Bronze
    # history now links that name unambiguously to a domain-key group.
    current_name_rows = session.scalars(
        select(SilverCompany).where(
            SilverCompany.is_current.is_(True),
            SilverCompany.company_key.startswith("name:"),
        )
    ).all()
    for old_row in current_name_rows:
        matching_domains = name_to_domain_keys.get(
            normalise_company_name(old_row.company_name), set()
        )
        if len(matching_domains) == 1 and next(iter(matching_domains)) in groups:
            old_row.is_current = False
            old_row.effective_to = now
            old_row.updated_at = utcnow()
            summary["identity_merges"] += 1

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
            # Business attributes are unchanged, so do not create an SCD version.
            # Still refresh source lineage and quality metadata: a newly arrived
            # CRM record can enrich provenance without changing tracked columns.
            for field, value in values.items():
                setattr(current, field, value)
            current.updated_at = utcnow()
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
