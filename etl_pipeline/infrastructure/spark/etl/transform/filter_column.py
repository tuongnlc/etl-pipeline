from etl_pipeline.templates.etl.transform.base import TransformStep
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DateType, StringType, TimestampType


class FilterByDate(TransformStep):
    """
        Filter rows by a date value on a given column.

        The column can be a date/timestamp column or a string column;
        the value is a date string (e.g. "2024-01-01").

        Config example:
            transform_steps:
              - kind: etl_pipeline.infrastructure.spark.etl.transform.filter_column.FilterByDate
                spec:
                  column: date
                  value: "2024-01-01"
    """

    def __init__(self, column: str, value: str) -> None:
        self.column = column
        self.value = value

    def _to_column(self, df: DataFrame) -> Column:
        """
            Cast the target column to date so it can be compared with the value.
        """
        field = next((f for f in df.schema.fields if f.name == self.column), None)
        expr = F.col(self.column)

        if field is not None:
            if isinstance(field.dataType, TimestampType):
                return expr.cast("date")
            if isinstance(field.dataType, DateType):
                return expr
            if isinstance(field.dataType, StringType):
                return F.to_date(expr)
        return expr.cast("date")

    def transform(self, df: DataFrame) -> DataFrame:
        """
            Keep only rows where the date column equals self.value.
        """
        if not self.column or not self.value:
            return df

        return df.filter(self._to_column(df) == F.to_date(F.lit(self.value)))
