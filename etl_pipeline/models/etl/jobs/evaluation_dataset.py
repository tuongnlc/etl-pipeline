from dataclasses import dataclass
from typing import Any


@dataclass
class EvaluationDatasetConfig:
    """
        Configuration for building an evaluation dataset (MLflow GenAI)
    """
    catalog: str
    schema: str
    table_name: str
    experiment_name: str
    evaluation_data: list[dict[str, Any]]
