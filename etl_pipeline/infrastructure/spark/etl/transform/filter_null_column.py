from etl_pipeline.templates.etl.transform.base import TransformStep
from pyspark.sql import DataFrame


class FilterNullColumn(TransformStep):
    """
        FilterNullColumn with filter_columns list
    """
    def __init__(self, filter_columns: list = None) -> None:
        self.filter_columns = filter_columns

    def transform(self, df: DataFrame) -> DataFrame:
        """
            Drop rows having null in filter_columns
        """
        if not self.filter_columns:
            return df
        return df.dropna(subset=self.filter_columns)
