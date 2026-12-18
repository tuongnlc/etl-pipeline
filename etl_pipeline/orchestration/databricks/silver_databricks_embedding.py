from datetime import datetime

from pyspark.sql import SparkSession

from etl_pipeline.infrastructure.spark.etl.extract.delta_extractor import DeltaExtractorWithSpark
from etl_pipeline.infrastructure.spark.etl.load.delta_loader import DeltaMergeLoaderWithSpark
from etl_pipeline.infrastructure.spark.etl.transform.spark_transform import SparkTransform
from etl_pipeline.jobs.silver_databricks_embedding import SilverDatabricksEmbedding
from etl_pipeline.models.etl.extractor.delta_extractor_with_spark import DeltaExtractorWithSparkConfig
from etl_pipeline.models.etl.jobs.silver_databricks_embedding import SilverDatabricksEmbeddingConfig
from etl_pipeline.utils.jobargs import etl_job_args_utils


def main():
    """
        Entry point cho Databricks python_wheel_task.

        Config được nạp từ đường dẫn truyền qua tham số `--job_config`
        (xem etl_job_args_utils để biết cách parse).
    """
    args = etl_job_args_utils()
    job_config: SilverDatabricksEmbeddingConfig = args.job_config

    if not isinstance(job_config, SilverDatabricksEmbeddingConfig):
        raise ValueError("job_config must be of type SilverDatabricksEmbeddingConfig")

    if not isinstance(job_config.extractor, DeltaExtractorWithSparkConfig):
        raise ValueError("extractor must be of type DeltaExtractorWithSparkConfig")

    spark = SparkSession.builder.getOrCreate()

    extractor = DeltaExtractorWithSpark(
        table_uri=job_config.extractor.table_uri,
        spark=spark,
    )

    # Transform steps được khai báo trong config (spark_config/silver_databricks_embedding.yaml).
    transform_steps = (
        job_config.transform.transform_steps
        if job_config.transform is not None
        else []
    )

    loader = None
    if job_config.loader is not None:
        loader = DeltaMergeLoaderWithSpark(
            delta_table_name=job_config.loader.delta_table_name,
            spark=spark,
            merge_keys=job_config.loader.merge_keys,
        )

    # execution_date: giống fallback trong config_loader (CLI hoặc ngày hiện tại).
    execution_date = args.execution_date 
    print(f"Start embedding processing data for : {execution_date}")

    silver_databricks_embedding_job = SilverDatabricksEmbedding(
        extractor=extractor,
        transform=SparkTransform(),
        transform_steps=transform_steps,
        loader=loader,
    )
    silver_databricks_embedding_job.run()


if __name__ == "__main__":
    main()
