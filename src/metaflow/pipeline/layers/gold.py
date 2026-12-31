"""Gold layer: enrich current Silver companies with business-facing scores."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from metaflow.infrastructure.database.models import GoldCompany, SilverCompany, utcnow
from metaflow.intelligence.ml_scoring import DEFAULT_MODEL_PATH, predict_company
from metaflow.intelligence.signals import score_company


def _distinct_source_count(source_names: str | None) -> int:
    """Count unique source systems in Silver's comma-separated source list."""
    sources = {name.strip() for name in (source_names or "").split(",") if name.strip()}
    return max(1, len(sources))


def build_gold(
    session: Session,
    gold_root: str | Path = "data/gold",
    model_path: str | Path = DEFAULT_MODEL_PATH,
) -> dict[str, Any]:
    """Score every current Silver company and persist a JSONL consumer export.

    Rule scoring remains deterministic. ML scoring is additional and may
    explicitly fall back when no trained model artifact is available.
    """
    current = session.scalars(
        select(SilverCompany)
        .where(SilverCompany.is_current.is_(True))
        .order_by(SilverCompany.company_key)
    ).all()
    rows: list[dict[str, Any]] = []

    for silver in current:
        company = {
            "company_name": silver.company_name,
            "domain": silver.domain,
            "country_code": silver.country_code,
            "employee_count": silver.employee_count,
            "industry": silver.industry,
            "signals_text": silver.signals_text,
            # Count CRM systems, not individual source rows; two Salesforce
            # records still represent one source system.
            "source_count": _distinct_source_count(silver.source_name),
            "quality_flags": silver.quality_flags_json or [],
        }
        scored = score_company(company)
        ml = predict_company({**company, "signals": scored["signals"]}, model_path)
        gold = session.scalar(
            select(GoldCompany).where(GoldCompany.company_key == silver.company_key)
        )
        values = {
            "company_key": silver.company_key,
            "company_name": silver.company_name,
            "domain": silver.domain,
            "country_code": silver.country_code,
            "employee_count": silver.employee_count,
            "industry": silver.industry,
            "lead_score": scored["lead_score"],
            "ml_score": ml["ml_score"],
            "ml_probability": ml["ml_probability"],
            "ml_action": ml["ml_action"],
            "ml_method": ml["ml_method"],
            "ml_model_version": ml["ml_model_version"],
            "ml_top_features_json": ml["ml_top_features"],
            "ml_explanation": ml["ml_explanation"],
            "signals_json": scored["signals"],
            "score_reasons_json": scored["reasons"],
            "explanation": scored["explanation"],
            "confidence": scored["confidence"],
            "updated_at": utcnow(),
        }
        if gold is None:
            session.add(GoldCompany(**values))
        else:
            for field, value in values.items():
                setattr(gold, field, value)
        rows.append({**values, "updated_at": values["updated_at"].isoformat()})

    session.commit()

    root = Path(gold_root)
    root.mkdir(parents=True, exist_ok=True)
    output = root / "companies.jsonl"
    rows.sort(
        key=lambda row: (
            -(row["ml_score"] if row["ml_score"] is not None else row["lead_score"]),
            row["company_name"],
        )
    )
    output.write_text(
        "".join(json.dumps(row, sort_keys=True) + "\n" for row in rows),
        encoding="utf-8",
    )
    return {
        "gold_companies": len(rows),
        "gold_file": str(output),
        "ml_method": rows[0]["ml_method"] if rows else None,
        "ml_model_version": rows[0]["ml_model_version"] if rows else None,
        "rows": rows,
    }
