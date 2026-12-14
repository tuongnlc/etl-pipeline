from abc import ABC, abstractmethod
from typing import Any, Callable


class BaseEvaluation(ABC):
    @abstractmethod
    def evaluate(self, predict_fn: Callable[..., Any], data: Any) -> dict[str, Any]:
        raise NotImplementedError("evaluate method must be implemented")
