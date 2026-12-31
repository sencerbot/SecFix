"""Buying-signal classification and deterministic lead scoring.

AI-ready interface: ``classify_signals`` returns a structured dict that an
LLM implementation could also return. Today it is transparent rules — no
fake LLM claim. Rules remain the fallback when a model is down or unsure.
Deterministic code owns the score; AI only proposes signal judgement.
"""

from __future__ import annotations

import re
from typing import Any, Protocol


class SignalClassifier(Protocol):
    def classify(self, text: str) -> dict[str, Any]: ...


SIGNAL_RULES: dict[str, str] = {
    "hiring_security": r"\b(ciso|security engineer|compliance manager|iso 27001|soc 2)\b",
    "enterprise_customers": r"\b(enterprise|fortune 500|banks|banking|insurance)\b",
    "growing": r"\b(series [a-d]|funding|expanding|new office|growing)\b",
}


class RulesSignalClassifier:
    """Transparent keyword classifier; also the production fallback."""

    def classify(self, text: str) -> dict[str, Any]:
        lowered = (text or "").lower()
        hits = {name: bool(re.search(pattern, lowered)) for name, pattern in SIGNAL_RULES.items()}
        return {
            "signals": hits,
            "method": "rules-fallback",
            "confidence": 0.9 if any(hits.values()) else 0.4,
        }


def classify_signals(text: str, classifier: SignalClassifier | None = None) -> dict[str, Any]:
    if classifier is None:
        # Optional local LLM (Ollama), disabled unless env-configured.
        from metaflow.intelligence.llm_classifier import classifier_from_env

        classifier = classifier_from_env() or RulesSignalClassifier()
    return classifier.classify(text)


def score_company(company: dict[str, Any]) -> dict[str, Any]:
    """Deterministic 0-100 score with plain-English reasons."""
    ai = classify_signals(company.get("signals_text") or "")
    signals = ai["signals"]
    score = 0
    reasons: list[str] = []
    employees = company.get("employee_count")
    if isinstance(employees, int) and 50 <= employees <= 2000:
        score += 30
        reasons.append(f"{employees} employees (ICP size)")
    if (company.get("country_code") or "") in {"DE", "NL", "GB", "FR", "CH", "AT"}:
        score += 20
        reasons.append(f"{company['country_code']} (EU/UK compliance market)")
    if signals.get("hiring_security"):
        score += 30
        reasons.append("hiring security/compliance — likely needs ISO 27001/SOC 2")
    if signals.get("enterprise_customers"):
        score += 10
        reasons.append("sells to enterprises, who will ask for compliance proof")
    if signals.get("growing"):
        score += 10
        reasons.append("growing — compliance pressure rises with headcount")
    action = "Call today" if score >= 70 else "Nurture" if score >= 40 else "Skip for now"
    why = "; ".join(reasons) or "no strong signals yet"
    return {
        "lead_score": score,
        "signals": signals,
        "method": ai["method"],
        "confidence": ai["confidence"],
        "reasons": reasons,
        "explanation": f"{action} ({score}/100): {company.get('company_name')} — {why}.",
    }
