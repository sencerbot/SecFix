"""Gold layer: business-ready companies with score, signals and explanation."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from metaflow.ai.signals import score_company
from metaflow.database.models import GoldCompany, SilverCompany, utcnow


def build_gold(session: Session, gold_root: str | Path = "data/gold") -> dict[str, Any]:
    current = session.scalars(
        select(SilverCompany)
        .where(SilverCompany.is_current.is_(True))
        .order_by(SilverCompany.company_key)
    ).all()
    rows: list[dict[str, Any]] = []
    for silver in current:
        scored = score_company({
            "company_name": silver.company_name,
            "country_code": silver.country_code,
            "employee_count": silver.employee_count,
            "signals_text": silver.signals_text,
        })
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
    rows.sort(key=lambda r: (-r["lead_score"], r["company_name"]))
    output.write_text(
        "".join(json.dumps(row, sort_keys=True) + "\n" for row in rows), encoding="utf-8"
    )
    return {"gold_companies": len(rows), "gold_file": str(output), "rows": rows}
