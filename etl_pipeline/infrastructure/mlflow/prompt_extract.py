from typing import Any

from mlflow.genai.prompts import load_prompt

from etl_pipeline.templates.etl.extract.prompt_extractor import PromptExtractor


class PromptExtractorWithMLflow(PromptExtractor):
    def __init__(
        self,
        prompt_name: str,
        prompt_versions: list[int],
    ) -> None:
        self.prompt_name = prompt_name
        self.prompt_versions = prompt_versions

    def extract(self) -> list[Any]:
        """
            Load từng phiên bản prompt từ MLflow Prompt Registry.

            ``prompt_name`` là base name (vd ``prompts:/name``), ghép với từng
            version trong ``prompt_versions``.
        """
        return [
            load_prompt(name_or_uri=f"{self.prompt_name}/{version}")
            for version in self.prompt_versions
        ]
