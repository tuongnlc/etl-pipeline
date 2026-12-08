"""Entry point cho Databricks python_wheel_task: tạo evaluation dataset (MLflow GenAI)."""

from __future__ import annotations

from etl_pipeline.jobs.evaluation_dataset_builder.evaluation_dataset_builder_v1 import (
    EvaluationDatasetBuilder,
)
from etl_pipeline.models.etl.jobs.evaluation_dataset import EvaluationDatasetConfig
from etl_pipeline.utils.jobargs import etl_job_args_utils


def main() -> None:
    """
        Entry point cho Databricks python_wheel_task.

        Config được nạp từ đường dẫn truyền qua tham số `--job_config`
        (xem etl_job_args_utils để biết cách parse).
    """
    args = etl_job_args_utils()
    job_config: EvaluationDatasetConfig = args.job_config

    builder = EvaluationDatasetBuilder(
        catalog=job_config.catalog,
        schema=job_config.schema,
        table_name=job_config.table_name,
        experiment_name=job_config.experiment_name,
        evaluation_data=job_config.evaluation_data,
    ).build()

    print(f"Đã ghi {len(job_config.evaluation_data)} test case vào {builder.full_name}")


if __name__ == "__main__":
    main()
