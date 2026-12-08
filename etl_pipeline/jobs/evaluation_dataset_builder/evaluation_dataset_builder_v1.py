"""Builder tạo và ghi dữ liệu cho evaluation dataset (MLflow GenAI)."""

from __future__ import annotations

from typing import Any

import mlflow
import mlflow.genai.datasets


class EvaluationDatasetBuilder:
    """Chỉ làm một việc: tạo evaluation dataset và ghi test case vào đó."""

    def __init__(
        self,
        catalog: str,
        schema: str,
        table_name: str,
        experiment_name: str,
        evaluation_data: list[dict[str, Any]],
    ) -> None:
        self.catalog = catalog
        self.schema = schema
        self.table_name = table_name
        self.experiment_name = experiment_name
        self.evaluation_data = evaluation_data

    @property
    def full_name(self) -> str:
        return f"{self.catalog}.{self.schema}.{self.table_name}"

    def create(self):
        """Set MLflow experiment rồi tạo dataset ``catalog.schema.table``.

        ``mlflow.genai.datasets.create_dataset`` yêu cầu có experiment đang active
        (nếu không sẽ lỗi ``experiment_ids must not be empty``).

        Idempotent: nếu dataset đã tồn tại (``ALREADY_EXISTS``) thì lấy lại dataset
        hiện có thay vì fail.
        """
        mlflow.set_experiment(self.experiment_name)
        try:
            self._dataset = mlflow.genai.datasets.create_dataset(name=self.full_name)
        except Exception as error:  # noqa: BLE001
            if "ALREADY_EXISTS" not in str(error):
                raise
            self._dataset = mlflow.genai.datasets.get_dataset(name=self.full_name)
        return self._dataset

    def merge(self):
        """Ghi/ghi đè theo khoá các test case vào dataset."""
        self._dataset = self._dataset.merge_records(self.evaluation_data)
        return self._dataset

    def build(self):
        """Điểm vào chính: tạo dataset rồi ghi toàn bộ test case."""
        self.create()
        self.merge()
        return self
