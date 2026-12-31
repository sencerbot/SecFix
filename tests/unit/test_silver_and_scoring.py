"""Unit tests for deterministic transformation and signal-scoring helpers."""

from metaflow.intelligence.signals import classify_signals, score_company
from metaflow.pipeline.layers.gold import _distinct_source_count
from metaflow.pipeline.layers.silver import (
    normalise_domain,
    parse_employee_count,
    standardise_country,
)


def test_domain_normalisation() -> None:
    assert normalise_domain("https://www.Acme.de/") == "acme.de"
    assert normalise_domain("www.acme.de") == "acme.de"
    assert normalise_domain(None) is None


def test_employee_parsing() -> None:
    assert parse_employee_count("200 employees") == (200, None)
    assert parse_employee_count("Unknown") == (None, "invalid_employee_count")
    assert parse_employee_count(None) == (None, "missing_employee_count")


def test_employee_parser_rejects_ambiguous_values() -> None:
    # Taking only the first number would turn a range or magnitude into bad data.
    assert parse_employee_count("200-500") == (None, "invalid_employee_count")
    assert parse_employee_count("1.5 million") == (None, "invalid_employee_count")
    assert parse_employee_count(-10) == (None, "invalid_employee_count")
    assert parse_employee_count(250.0) == (250, None)


def test_country_standardisation() -> None:
    assert standardise_country("GERMANY") == ("DE", None)
    assert standardise_country("USA") == ("US", None)
    assert standardise_country("United Kingdom") == ("GB", None)
    assert standardise_country(None)[0] is None


def test_signal_classification_and_scoring() -> None:
    result = classify_signals("Hiring a CISO, ISO 27001, enterprise banking customers")
    assert result["signals"]["hiring_security"] is True
    assert result["method"] == "rules-fallback"
    scored = score_company({
        "company_name": "Acme GmbH", "country_code": "DE", "employee_count": 240,
        "signals_text": "Hiring a CISO and compliance manager. Enterprise banking customers.",
    })
    assert scored["lead_score"] >= 70
    assert scored["explanation"].startswith("Call today")


def test_gold_source_count_counts_systems_not_rows() -> None:
    assert _distinct_source_count("salesforce,salesforce,hubspot") == 2
    assert _distinct_source_count("salesforce") == 1
    assert _distinct_source_count(None) == 1
