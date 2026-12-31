"""ML lead scoring v2: logistic regression on a synthetic labelled dataset.

Honesty note: the real Gold layer has 8 companies. That is far too little
data to train anything. This module therefore generates a larger synthetic
dataset (default 4,000 companies) from a hidden propensity function plus
noise, and trains an interpretable logistic regression on it. The model
learns the *shape* of a plausible GTM propensity function; it has never seen
a real won/lost deal. Metrics below measure recovery of the synthetic
generating process, not real-world predictive performance. Replace the
synthetic labels with real CRM outcomes before trusting this in production.

Design rules kept from v1:
- Deterministic rule score remains as fallback/comparison.
- No target leakage: the rule score is not a feature, and labels are noisy
  Bernoulli draws, not a deterministic function of the features.
- If the model artifact is missing, scoring falls back to rules and says so.
"""

from __future__ import annotations

import json
import math
import pickle
import random
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from metaflow.intelligence.signals import classify_signals

MODEL_VERSION = "ml-v2-logreg-1"
DEFAULT_MODEL_PATH = Path("data/storage/models/lead_scorer.pkl")
COMPLIANCE_COUNTRIES = {"DE", "NL", "GB", "FR", "CH", "AT"}
INDUSTRIES = ["saas", "fintech", "healthcare", "manufacturing", "retail", "other"]

FEATURE_NAMES = [
    "log_employees",
    "employees_missing",
    "icp_band",
    "compliance_market",
    "industry_saas",
    "industry_fintech",
    "industry_healthcare",
    "industry_manufacturing",
    "industry_retail",
    "signal_security",
    "signal_enterprise",
    "signal_growing",
    "signal_count",
    "source_count",
    "quality_flag_count",
    "has_domain",
]

FEATURE_LABELS = {
    "log_employees": "company size",
    "employees_missing": "missing employee count",
    "icp_band": "ICP size band (50-2000 employees)",
    "compliance_market": "EU/UK compliance market",
    "industry_saas": "SaaS industry",
    "industry_fintech": "fintech industry",
    "industry_healthcare": "healthcare industry",
    "industry_manufacturing": "manufacturing industry",
    "industry_retail": "retail industry",
    "signal_security": "hiring security/compliance",
    "signal_enterprise": "enterprise customers",
    "signal_growing": "growth signal",
    "signal_count": "number of buying signals",
    "source_count": "seen in multiple sources",
    "quality_flag_count": "data-quality flags",
    "has_domain": "has a domain",
}


def extract_features(company: dict[str, Any]) -> dict[str, float]:
    """Features available at scoring time only. No rule score, no label."""
    employees = company.get("employee_count")
    signals = company.get("signals") or classify_signals(
        company.get("signals_text") or ""
    )["signals"]
    industry = str(company.get("industry") or "other").lower()
    quality = company.get("quality_flags") or []
    quality_count = quality if isinstance(quality, int) else len(quality)
    return {
        "log_employees": math.log1p(employees) if isinstance(employees, int) else 0.0,
        "employees_missing": 0.0 if isinstance(employees, int) else 1.0,
        "icp_band": 1.0 if isinstance(employees, int) and 50 <= employees <= 2000 else 0.0,
        "compliance_market": 1.0
        if (company.get("country_code") or "") in COMPLIANCE_COUNTRIES
        else 0.0,
        "industry_saas": 1.0 if industry == "saas" else 0.0,
        "industry_fintech": 1.0 if industry == "fintech" else 0.0,
        "industry_healthcare": 1.0 if industry == "healthcare" else 0.0,
        "industry_manufacturing": 1.0 if industry == "manufacturing" else 0.0,
        "industry_retail": 1.0 if industry == "retail" else 0.0,
        "signal_security": 1.0 if signals.get("hiring_security") else 0.0,
        "signal_enterprise": 1.0 if signals.get("enterprise_customers") else 0.0,
        "signal_growing": 1.0 if signals.get("growing") else 0.0,
        "signal_count": float(sum(1 for v in signals.values() if v)),
        "source_count": float(company.get("source_count") or 1),
        "quality_flag_count": float(quality_count),
        "has_domain": 1.0 if company.get("domain") else 0.0,
    }


def _sigmoid(x: float) -> float:
    return 1.0 / (1.0 + math.exp(-x))


def generate_synthetic_dataset(
    n: int = 4000, seed: int = 42
) -> tuple[list[dict[str, float]], list[int], list[dict[str, Any]]]:
    """Deterministic synthetic companies + noisy labels.

    Label = Bernoulli(p) where p comes from a hidden propensity logit with
    interactions and Gaussian noise. The model must recover this from
    features; it cannot memorise a deterministic rule.
    """
    rng = random.Random(seed)
    countries = ["DE", "GB", "NL", "FR", "CH", "AT", "US", "IN", "ES", "PL"]
    country_weights = [18, 16, 10, 9, 6, 5, 16, 8, 6, 6]
    industry_weights = [26, 18, 14, 14, 12, 16]
    rows: list[dict[str, float]] = []
    labels: list[int] = []
    companies: list[dict[str, Any]] = []
    for i in range(n):
        employees = int(rng.lognormvariate(math.log(180), 1.15))
        employees = max(3, min(employees, 20000))
        if rng.random() < 0.06:
            employees_value: int | None = None
        else:
            employees_value = employees
        country = rng.choices(countries, weights=country_weights)[0]
        industry = rng.choices(INDUSTRIES, weights=industry_weights)[0]
        size_factor = 1.0 if 50 <= employees <= 2000 else 0.55
        p_security = 0.34 * size_factor * (1.25 if industry in {"saas", "fintech"} else 0.85)
        signals = {
            "hiring_security": rng.random() < p_security,
            "enterprise_customers": rng.random() < 0.30 * size_factor,
            "growing": rng.random() < 0.36,
        }
        source_count = 2 if rng.random() < 0.45 else 1
        quality_flags = sum(1 for _ in range(3) if rng.random() < 0.16)
        has_domain = rng.random() > 0.08
        company = {
            "company_name": f"SyntheticCo-{i}",
            "employee_count": employees_value,
            "country_code": country,
            "industry": industry,
            "signals": signals,
            "source_count": source_count,
            "quality_flags": quality_flags,
            "domain": f"synthetic{i}.example" if has_domain else None,
        }
        f = extract_features(company)
        logit = -3.55
        logit += 1.15 * f["icp_band"]
        logit += 0.12 * f["log_employees"]
        logit += 0.85 * f["compliance_market"]
        logit += 1.55 * f["signal_security"]
        logit += 0.70 * f["signal_enterprise"]
        logit += 0.60 * f["signal_growing"]
        logit += 0.50 * f["signal_security"] * f["compliance_market"]  # interaction
        logit += 0.35 * f["industry_saas"] + 0.45 * f["industry_fintech"]
        logit += 0.10 * f["industry_healthcare"] - 0.15 * f["industry_retail"]
        logit += 0.28 * (f["source_count"] - 1)
        logit -= 0.35 * f["quality_flag_count"]
        logit -= 0.55 * f["employees_missing"]
        logit += 0.30 * f["has_domain"]
        logit += rng.gauss(0, 0.75)  # unobserved propensity noise
        label = 1 if rng.random() < _sigmoid(logit) else 0
        rows.append(f)
        labels.append(label)
        companies.append(company)
    return rows, labels, companies


def _matrix(rows: list[dict[str, float]]) -> list[list[float]]:
    return [[row[name] for name in FEATURE_NAMES] for row in rows]


def train_model(
    model_path: str | Path = DEFAULT_MODEL_PATH, n: int = 4000, seed: int = 42
) -> dict[str, Any]:
    """Train logistic regression, compare with gradient boosting, persist."""
    from sklearn.ensemble import HistGradientBoostingClassifier
    from sklearn.linear_model import LogisticRegression
    from sklearn.metrics import (
        brier_score_loss,
        f1_score,
        precision_score,
        recall_score,
        roc_auc_score,
    )
    from sklearn.model_selection import train_test_split
    from sklearn.pipeline import Pipeline
    from sklearn.preprocessing import StandardScaler

    rows, labels, _ = generate_synthetic_dataset(n=n, seed=seed)
    x = _matrix(rows)
    x_train, x_test, y_train, y_test = train_test_split(
        x, labels, test_size=0.25, random_state=seed, stratify=labels
    )

    def evaluate(model: Any) -> dict[str, float]:
        proba = [p[1] for p in model.predict_proba(x_test)]
        pred = [1 if p >= 0.5 else 0 for p in proba]
        return {
            "roc_auc": round(float(roc_auc_score(y_test, proba)), 4),
            "precision": round(float(precision_score(y_test, pred, zero_division=0)), 4),
            "recall": round(float(recall_score(y_test, pred, zero_division=0)), 4),
            "f1": round(float(f1_score(y_test, pred, zero_division=0)), 4),
            "brier": round(float(brier_score_loss(y_test, proba)), 4),
        }

    logreg = Pipeline(
        [
            ("scaler", StandardScaler()),
            ("clf", LogisticRegression(max_iter=1000, random_state=seed)),
        ]
    )
    logreg.fit(x_train, y_train)
    boosting = HistGradientBoostingClassifier(random_state=seed)
    boosting.fit(x_train, y_train)

    metadata: dict[str, Any] = {
        "model_version": MODEL_VERSION,
        "model_type": "logistic_regression",
        "trained_at": datetime.now(UTC).isoformat(),
        "training_rows": len(x_train),
        "test_rows": len(x_test),
        "dataset_rows": n,
        "label_positive_rate": round(sum(labels) / len(labels), 4),
        "features": FEATURE_NAMES,
        "metrics": evaluate(logreg),
        "comparison_hist_gradient_boosting": evaluate(boosting),
        "synthetic_data_disclaimer": (
            "Trained on synthetic companies with labels from a hidden propensity "
            "function plus noise. The 8 real Gold companies are too few to "
            "train on. Metrics measure recovery of the synthetic process, "
            "not real-world deal prediction."
        ),
    }
    path = Path(model_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("wb") as fh:
        pickle.dump({"model": logreg, "metadata": metadata}, fh)
    path.with_suffix(".json").write_text(json.dumps(metadata, indent=2), encoding="utf-8")
    return metadata


def load_model(model_path: str | Path = DEFAULT_MODEL_PATH) -> dict[str, Any] | None:
    path = Path(model_path)
    if not path.exists():
        return None
    try:
        with path.open("rb") as fh:
            bundle = pickle.load(fh)  # noqa: S301 - local artifact we trained
    except Exception:
        return None
    return bundle if isinstance(bundle, dict) and "model" in bundle else None


def ensure_model(model_path: str | Path = DEFAULT_MODEL_PATH) -> dict[str, Any]:
    """Train if the artifact is missing; used by the demo for fresh clones."""
    bundle = load_model(model_path)
    if bundle is not None:
        return bundle["metadata"]
    return train_model(model_path)


def predict_company(
    company: dict[str, Any], model_path: str | Path = DEFAULT_MODEL_PATH
) -> dict[str, Any]:
    """ML probability + top contributing features, or explicit fallback."""
    bundle = load_model(model_path)
    if bundle is None:
        return {
            "ml_score": None,
            "ml_probability": None,
            "ml_action": None,
            "ml_method": "rules-fallback (no ML model artifact; run train-ml)",
            "ml_model_version": None,
            "ml_top_features": [],
            "ml_explanation": "ML model not trained yet; deterministic rule score used.",
        }
    model = bundle["model"]
    metadata = bundle["metadata"]
    features = extract_features(company)
    vector = [[features[name] for name in FEATURE_NAMES]]
    probability = float(model.predict_proba(vector)[0][1])
    score = round(probability * 100)
    action = "Call today" if score >= 70 else "Nurture" if score >= 40 else "Skip for now"

    scaler = model.named_steps["scaler"]
    coef = model.named_steps["clf"].coef_[0]
    contributions = []
    for idx, name in enumerate(FEATURE_NAMES):
        standardised = (vector[0][idx] - scaler.mean_[idx]) / scaler.scale_[idx]
        contributions.append((name, float(coef[idx] * standardised)))
    contributions.sort(key=lambda item: -abs(item[1]))
    top = [
        {
            "feature": name,
            "label": FEATURE_LABELS[name],
            "contribution": round(value, 3),
            "direction": "increases" if value > 0 else "decreases",
        }
        for name, value in contributions[:3]
        if abs(value) > 0.01
    ]
    reasons = "; ".join(
        f"{item['label']} ({item['direction']} score)" for item in top
    ) or "no dominant features"
    return {
        "ml_score": score,
        "ml_probability": round(probability, 4),
        "ml_action": action,
        "ml_method": "logistic-regression (synthetic training data)",
        "ml_model_version": metadata.get("model_version", MODEL_VERSION),
        "ml_top_features": top,
        "ml_explanation": (
            f"ML {action} ({score}/100, p={probability:.2f}): "
            f"{company.get('company_name')} — {reasons}."
        ),
    }
