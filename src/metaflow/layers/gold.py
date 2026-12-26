"""Gold layer: business-ready companies with score, signals and explanation."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from metaflow.ai.ml_scoring import DEFAULT_MODEL_PATH, predict_company
from metaflow.ai.signals import score_company
from metaflow.database.models import GoldCompany, SilverCompany, utcnow


def build_gold(
    session: Session,
    gold_root: str | Path = "data/gold",
    model_path: str | Path = DEFAULT_MODEL_PATH,
) -> dict[str, Any]:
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
            "source_count": max(1, len(silver.source_record_ids_json or [])),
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
        key=lambda r: (-(r["ml_score"] if r["ml_score"] is not None else r["lead_score"]),
                       r["company_name"])
    )
    output.write_text(
        "".join(json.dumps(row, sort_keys=True) + "\n" for row in rows), encoding="utf-8"
    )
    return {
        "gold_companies": len(rows),
        "gold_file": str(output),
        "ml_method": rows[0]["ml_method"] if rows else None,
        "ml_model_version": rows[0]["ml_model_version"] if rows else None,
        "rows": rows,
    }
