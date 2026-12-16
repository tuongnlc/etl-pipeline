"""Parse tên scorer trong config -> instance trong ``mlflow.genai.scorers``."""

from __future__ import annotations

from typing import Any

import mlflow.genai.scorers as genai_scorers


def resolve_scorers(scores: list[str]) -> list[Any]:
    """Parse từng tên scorer (vd ``"Correctness"``) -> instance (vd ``Correctness()``)."""
    resolved: list[Any] = []
    for name in scores:
        scorer_cls = getattr(genai_scorers, name, None)
        if scorer_cls is None:
            raise ValueError(
                f"Scorer không tồn tại trong mlflow.genai.scorers: {name!r}"
            )
        resolved.append(scorer_cls())
    return resolved
