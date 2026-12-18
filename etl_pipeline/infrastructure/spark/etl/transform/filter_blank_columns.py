from etl_pipeline.templates.etl.transform.base import TransformStep
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


class FilterBlankColumns(TransformStep):
    """
        FilterBlankColumns with filter_columns list
    """
    def __init__(self, filter_columns: list = None) -> None:
        self.filter_columns = filter_columns

    def transform(self, df: DataFrame) -> DataFrame:
        """
            Drop rows having null or blank (empty/whitespace) in filter_columns
        """
        if not self.filter_columns:
            return df
        condition = F.lit(True)
        for column in self.filter_columns:
            condition = condition & F.col(column).isNotNull() & (
                F.trim(F.col(column).cast("string")) != ""
            )
        return df.filter(condition)
