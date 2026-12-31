"""Optional local-LLM signal classifier via Ollama. Disabled by default.

No LLM is downloaded, trained, or required. If METAFLOW_OLLAMA_MODEL is set,
signal classification is attempted against a local Ollama endpoint
(METAFLOW_OLLAMA_URL, default http://localhost:11434) with a short timeout,
strict JSON validation, and automatic fallback to transparent rules on any
error. Not tested against a live Ollama instance in this repo's CI.
"""

from __future__ import annotations

import json
import os
import urllib.request
from typing import Any

from metaflow.intelligence.signals import RulesSignalClassifier

SIGNAL_KEYS = ("hiring_security", "enterprise_customers", "growing")


def validate_llm_signals(payload: Any) -> dict[str, bool] | None:
    """Return a clean signals dict, or None if the LLM output is unusable."""
    if not isinstance(payload, dict):
        return None
    signals = payload.get("signals", payload)
    if not isinstance(signals, dict):
        return None
    if any(not isinstance(signals.get(key), bool) for key in SIGNAL_KEYS):
        return None
    return {key: bool(signals[key]) for key in SIGNAL_KEYS}


class OllamaSignalClassifier:
    def __init__(
        self,
        model: str,
        base_url: str = "http://localhost:11434",
        timeout_seconds: float = 5.0,
    ) -> None:
        self.model = model
        self.base_url = base_url.rstrip("/")
        self.timeout_seconds = timeout_seconds
        self.fallback = RulesSignalClassifier()

    def classify(self, text: str) -> dict[str, Any]:
        prompt = (
            "Classify buying signals in this company text. Reply with JSON only: "
            '{"signals": {"hiring_security": bool, "enterprise_customers": bool, '
            '"growing": bool}}\n\nText: ' + (text or "")
        )
        body = json.dumps(
            {"model": self.model, "prompt": prompt, "format": "json", "stream": False}
        ).encode("utf-8")
        request = urllib.request.Request(
            f"{self.base_url}/api/generate",
            data=body,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(request, timeout=self.timeout_seconds) as response:
                outer = json.loads(response.read().decode("utf-8"))
            signals = validate_llm_signals(json.loads(outer.get("response") or "{}"))
        except Exception:
            signals = None
        if signals is None:
            result = self.fallback.classify(text)
            result["method"] = "rules-fallback (ollama unavailable/invalid)"
            return result
        return {
            "signals": signals,
            "method": f"ollama:{self.model}",
            "confidence": 0.75,
        }


def classifier_from_env() -> OllamaSignalClassifier | None:
    model = os.getenv("METAFLOW_OLLAMA_MODEL")
    if not model:
        return None
    return OllamaSignalClassifier(
        model=model,
        base_url=os.getenv("METAFLOW_OLLAMA_URL", "http://localhost:11434"),
    )
