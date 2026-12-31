from metaflow.intelligence.llm_classifier import validate_llm_signals
from metaflow.intelligence.ml_scoring import (
    FEATURE_NAMES,
    generate_synthetic_dataset,
    predict_company,
    train_model,
)

COMPANY = {
    "company_name": "Acme GmbH",
    "domain": "acme.com",
    "country_code": "DE",
    "employee_count": 250,
    "industry": "saas",
    "signals_text": "Hiring a CISO. Enterprise banking customers.",
    "source_count": 2,
    "quality_flags": [],
}


def test_synthetic_dataset_deterministic_size_and_balance():
    rows1, labels1, _ = generate_synthetic_dataset(n=500, seed=7)
    rows2, labels2, _ = generate_synthetic_dataset(n=500, seed=7)
    assert rows1 == rows2 and labels1 == labels2
    assert len(rows1) == 500
    assert set(rows1[0]) == set(FEATURE_NAMES)
    assert "lead_score" not in rows1[0]  # no target leakage feature
    positive_rate = sum(labels1) / len(labels1)
    assert 0.1 < positive_rate < 0.7


def test_training_metrics_and_prediction_bounds(tmp_path):
    model_path = tmp_path / "models" / "lead_scorer.pkl"
    metadata = train_model(model_path, n=2000, seed=42)
    assert model_path.exists()
    assert model_path.with_suffix(".json").exists()
    assert metadata["metrics"]["roc_auc"] > 0.75
    assert metadata["metrics"]["f1"] > 0.4
    assert "synthetic" in metadata["synthetic_data_disclaimer"].lower()

    result = predict_company(COMPANY, model_path)
    assert result["ml_score"] is not None and 0 <= result["ml_score"] <= 100
    assert result["ml_probability"] is not None and 0.0 <= result["ml_probability"] <= 1.0
    assert result["ml_action"] in {"Call today", "Nurture", "Skip for now"}
    assert result["ml_model_version"] == metadata["model_version"]
    assert result["ml_top_features"]


def test_prediction_fallback_when_model_missing(tmp_path):
    result = predict_company(COMPANY, tmp_path / "missing.pkl")
    assert result["ml_score"] is None
    assert "rules-fallback" in result["ml_method"]


def test_llm_signal_validation():
    good = {"signals": {"hiring_security": True, "enterprise_customers": False,
                        "growing": True}}
    assert validate_llm_signals(good) == good["signals"]
    assert validate_llm_signals({"signals": {"hiring_security": "yes"}}) is None
    assert validate_llm_signals("not a dict") is None
    assert validate_llm_signals({}) is None
