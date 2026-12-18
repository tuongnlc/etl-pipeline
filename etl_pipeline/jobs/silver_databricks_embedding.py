from typing import Optional

from etl_pipeline.templates.etl.extract.base import BaseExtractor
from etl_pipeline.templates.etl.load.delta_loader import DeltaLoader
from etl_pipeline.templates.etl.transform.base import BaseTransform, TransformStep
from etl_pipeline.templates.pipeline.base import BasePipeline
from pyspark.sql import DataFrame



class SilverDatabricksEmbedding(BasePipeline):
    """
        SilverDatabricksEmbedding pipeline

        The pipeline including:
        - Extract data from Databricks Delta table
        - Transform data focusing on embedding
        - Load data to Databricks Delta table
    """
    def __init__(
            self,
            extractor: BaseExtractor,
            transform: Optional[BaseTransform] = None,
            transform_steps: Optional[list[TransformStep]] = None,
            loader: Optional[DeltaLoader] = None,
        ) -> None:
        self.extractor = extractor
        self.transformer = transform
        self.transform_steps = transform_steps or []
        self.loader = loader

    def extract(self) -> DataFrame:
        data_from_databricks = self.extractor.extract()
        return data_from_databricks

    def transform(self, df=None) -> DataFrame:
        """
            Transform dữ liệu bằng transformer + transform_steps.
            Sau mỗi transform step in ra tên step và số dòng của df.
            Nếu chưa cấu hình transformer thì trả về nguyên dữ liệu đầu vào.
        """

        for step in self.transform_steps:
            df = step.transform(df)
            print(f"Do transform: {type(step).__name__}")
            print(f"After do transform df have len {df.count()}")

        return df

    def load(self, df=None) -> None:
        """
            Load dữ liệu đã transform vào Delta table.
            Nếu chưa cấu hình loader thì bỏ qua.
        """
        print(f"Start load data to delta table. Len of df: {df.count()}")
        if self.loader is None:
            return

        self.loader.load(df)

    def run(self) -> None:
        """
            Run the pipeline.
        """
        data_ = self.extract()
        df = self.transform(data_)
        self.load(df)

