from mlflow.genai.prompts import load_prompt

from etl_pipeline.templates.etl.extract.prompt_extractor import PromptExtractor


class PromptExtractorWithMLflow(PromptExtractor):
    def __init__(
        self,
        prompt_name: str,
    ):
        self.prompt_name = prompt_name

    def extract(self):
        """
            Extract prompt from MLflow Prompt Registry
        """
        return load_prompt(name_or_uri=self.prompt_name)
