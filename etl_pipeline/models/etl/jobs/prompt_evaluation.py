from dataclasses import dataclass
from typing import Any


@dataclass
class PromptEvaluationConfig:
    """
        Configuration for evaluating & comparing prompt versions (MLflow GenAI)
    """
    experiment_name: str
    dataset_name: str
    prompt_name: str
    prompt_versions: list[int]
    # Kiểu evaluation (kind/spec), được parse thành config cụ thể.
    # Hiện hỗ trợ: SpeedConfig.
    evaluation: Any
