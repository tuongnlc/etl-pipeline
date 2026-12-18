from etl_pipeline.templates.etl.transform.base import TransformStep
from pyspark.sql import DataFrame


class CheckExistsByColumn(TransformStep):
    """
        Lọc các dòng trong DataFrame đầu vào CHƯA tồn tại ở bảng đích
        (chỉ giữ lại dòng chưa có trong destination).

        Config example:
            transform_steps:
              - kind: etl_pipeline.infrastructure.spark.etl.transform.check_exists_by_column.CheckExistsByColumn
                spec:
                  column: newspaper_url
                  catalog: test__ai_search
                  schema: test__embedding
                  table: test__embedding_destination_table
    """
    def __init__(
        self,
        column: str,
        catalog: str,
        schema: str,
        table: str,
    ) -> None:
        self.column = column
        self.catalog = catalog
        self.schema = schema
        self.table = table

    @property
    def destination_table(self) -> str:
        return f"{self.catalog}.{self.schema}.{self.table}"

    def transform(self, df: DataFrame) -> DataFrame:
        """
            Giữ lại các dòng của df có id chưa xuất hiện trong bảng đích.
        """
        destination = df.sparkSession.read.table(self.destination_table)
        return df.join(
            destination.select(self.column).distinct(),
            on=self.column,
            how="left_anti",
        )
