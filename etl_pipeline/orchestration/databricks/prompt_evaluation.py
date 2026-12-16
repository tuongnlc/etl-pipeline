"""Entry point cho Databricks python_wheel_task: đánh giá & so sánh nhiều phiên bản prompt (MLflow GenAI)."""

from __future__ import annotations

import mlflow
import mlflow.litellm

from etl_pipeline.infrastructure.mlflow.datset_extract import DatasetExtractorWithMLflow
from etl_pipeline.infrastructure.mlflow.evaluation.evaluation_factory import (
    build_evaluation,
)
from etl_pipeline.infrastructure.mlflow.prompt_extract import PromptExtractorWithMLflow
from etl_pipeline.jobs.evaluation_dataset_builder.prompt_evaluation_v1 import (
    PromptEvaluationPipeline,
)
from etl_pipeline.models.etl.jobs.prompt_evaluation import PromptEvaluationConfig
from etl_pipeline.utils.jobargs import etl_job_args_utils


def main() -> None:
    """
        Entry point cho Databricks python_wheel_task.

        Config được nạp từ đường dẫn truyền qua tham số `--job_config`
        (xem etl_job_args_utils để biết cách parse).
    """
    args = etl_job_args_utils()
    job_config: PromptEvaluationConfig = args.job_config

    mlflow.set_experiment(job_config.experiment_name)

    # Bật tracing cho các lời gọi litellm (mlflow.genai.evaluate không tự bật cho litellm).
    mlflow.litellm.autolog()

    dataset_extractor = DatasetExtractorWithMLflow(dataset_name=job_config.dataset_name)
    prompt_extractor = PromptExtractorWithMLflow(
        prompt_name=job_config.prompt_name,
        prompt_versions=job_config.prompt_versions,
    )

    # Dựng object evaluation từ config (kind/spec); factory chọn evaluator theo config.
    evaluation = build_evaluation(job_config.evaluation, job_config.prompt_versions)

    result = PromptEvaluationPipeline(
        dataset_extractor=dataset_extractor,
        prompt_extractor=prompt_extractor,
        prompt_versions=job_config.prompt_versions,
        evaluation=evaluation,
    ).run()

    print(result)


if __name__ == "__main__":
    main()
