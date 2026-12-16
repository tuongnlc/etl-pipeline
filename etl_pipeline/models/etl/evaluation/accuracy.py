from dataclasses import dataclass
from typing import Any


@dataclass
class AccuracyConfig:
    """
        Configuration cho một kiểu evaluation: Accuracy (đo độ chính xác của prompt).

        ``scores`` là danh sách tên scorer built-in của MLflow GenAI
        (vd ``Correctness``, ``RelevanceToQuery``); bắt buộc nằm trong danh sách
        scorer dựng sẵn (xem ``mlflow.genai.scorers.get_all_scorers``).
    """
    predict: dict[str, Any]
    scores: list[str]
