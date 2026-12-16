"""Factory chọn evaluator theo config (kind/spec) đã parse."""

from __future__ import annotations

from typing import Any, Callable

from etl_pipeline.infrastructure.mlflow.evaluation.prompt_evaluation import (
    PromptAccuracyBenchmark,
)
from etl_pipeline.infrastructure.mlflow.evaluation.speed_evaluation import (
    PromptSpeedBenchmark,
)
from etl_pipeline.models.etl.evaluation.accuracy import AccuracyConfig
from etl_pipeline.models.etl.evaluation.speed import SpeedConfig
from etl_pipeline.utils.config_loader import parse_config
from etl_pipeline.utils.mlflow_scorer_config_loader import resolve_scorers

# Map loại config -> hàm dựng evaluator tương ứng.
# Thêm loại evaluation mới chỉ cần đăng ký thêm 1 entry ở đây.
_EVALUATION_BUILDERS: dict[type[Any], Callable[[Any, list[int]], Any]] = {
    SpeedConfig: lambda config, prompt_versions: PromptSpeedBenchmark(
        input_data=config.predict,
        prompt_versions=prompt_versions,
        repeat=config.speed_repeat,
    ),
    AccuracyConfig: lambda config, prompt_versions: PromptAccuracyBenchmark(
        input_data=config.predict,
        prompt_versions=prompt_versions,
        scorers=resolve_scorers(config.scores),
    ),
}


def build_evaluation(config: Any, prompt_versions: list[int]) -> Any:
    """Dựng evaluator từ config (kind/spec).

    ``config`` có thể là dict envelope ``{"kind": ..., "spec": ...}`` (dạng thô
    trong YAML) hoặc object config đã parse (vd ``SpeedConfig``). Nếu là dict thì
    parse thành object trước, rồi factory chọn đúng evaluator theo ``type(config)``.
    """
    if isinstance(config, dict):
        config = parse_config(config)

    builder = _EVALUATION_BUILDERS.get(type(config))
    if builder is None:
        raise ValueError(
            f"Không hỗ trợ loại evaluation config: {type(config).__name__}"
        )
    return builder(config, prompt_versions)
