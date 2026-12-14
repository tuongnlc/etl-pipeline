"""Pipeline đánh giá & so sánh nhiều phiên bản prompt (MLflow GenAI)."""

from __future__ import annotations

from typing import Any

from etl_pipeline.templates.etl.extract.dataset_extractor import DatasetExtractor
from etl_pipeline.templates.etl.extract.prompt_extractor import PromptExtractor
from etl_pipeline.templates.pipeline.base import BaseEvaluationPipeline


class PromptEvaluationPipeline(BaseEvaluationPipeline):
    """
        PromptEvaluationPipeline: so sánh nhiều phiên bản prompt.

        Thứ tự chạy: extract_evaluation_data -> extract_evaluation_prompt -> evaluate.
    """

    def __init__(
        self,
        dataset_extractor: DatasetExtractor,
        prompt_extractor: PromptExtractor,
        prompt_versions: list[int],
        evaluation: Any,
    ) -> None:
        self.dataset_extractor = dataset_extractor
        self.prompt_extractor = prompt_extractor
        self.prompt_versions = prompt_versions
        self.evaluation = evaluation

    def extract_evaluation_data(self) -> Any:
        """
            Bước bắt buộc. Load dataset evaluation
        """
        self.evaluation_data = self.dataset_extractor.extract()
        return self.evaluation_data

    def extract_evaluation_prompt(self) -> dict[int, Any]:
        """
            Bước bắt buộc. Load từng version prompt và map version -> template.
        """
        prompts = self.prompt_extractor.extract()
        self.prompt_templates = {
            version: prompt.template
            for version, prompt in zip(self.prompt_versions, prompts)
        }
        return self.prompt_templates

    def evaluate(self) -> dict[str, Any]:
        """
            Bước bắt buộc. Chạy evaluate cho từng phiên bản prompt rồi tổng hợp metric.
        """
        return self.evaluation.run(self.evaluation_data, self.prompt_templates)

    def run(self) -> dict[str, Any]:
        """
            Trigger ba bước: extract data -> extract prompt -> evaluate.
        """
        self.extract_evaluation_data()
        self.extract_evaluation_prompt()
        return self.evaluate()
