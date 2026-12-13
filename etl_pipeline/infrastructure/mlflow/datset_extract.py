from mlflow.genai.datasets import get_dataset

from etl_pipeline.templates.etl.extract.dataset_extractor import DatasetExtractor


class DatasetExtractorWithMLflow(DatasetExtractor):
    def __init__(
        self,
        dataset_name: str,
    ):
        self.dataset_name = dataset_name

    def extract(self):
        """
            Extract dataset from MLflow GenAI
        """
        return get_dataset(name=self.dataset_name)
