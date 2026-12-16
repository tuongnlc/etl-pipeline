"""Benchmark độ chính xác (accuracy) của prompt."""

from __future__ import annotations

import os
import time
from typing import Any, Callable

import mlflow
from litellm import RateLimitError, completion

# Free tier Google AI Studio giới hạn 15 request/phút/model -> tối thiểu 4s giữa 2 request.
_MIN_REQUEST_INTERVAL_S = 60 / 15
# Số lần thử lại khi bị 429 trước khi bỏ cuộc.
_MAX_RETRIES = 3


class PromptAccuracyBenchmark:
    """
        PromptAccuracyBenchmark: đo độ chính xác của prompt qua mlflow.genai.evaluate.

        - ``input_data`` là các tham số tĩnh (config) truyền vào mỗi lần gọi:
          ``model_name``, ``api_key``, ``base_url``. ``model_name`` phải kèm
          provider prefix (vd ``gemini/...``).
        - ``scorers`` là danh sách scorer của MLflow GenAI (vd ``Correctness()``).
        - ``question`` / ``question_context`` lấy từ evaluation dataset.
    """

    def __init__(
        self,
        input_data: dict[str, Any],
        prompt_versions: list[int],
        scorers: list[Any],
    ) -> None:
        self.input_data = input_data
        self.prompt_versions = prompt_versions
        self.scorers = scorers
        # Mốc thời gian request gần nhất, dùng để throttle tốc độ gọi.
        self._last_request_ts = 0.0

    def _throttle(self) -> None:
        """Chờ để đảm bảo khoảng cách tối thiểu giữa 2 request (tránh vượt RPM)."""
        wait = _MIN_REQUEST_INTERVAL_S - (time.perf_counter() - self._last_request_ts)
        if wait > 0:
            time.sleep(wait)
        self._last_request_ts = time.perf_counter()

    def make_predict_fn(
        self, prompt_template: list[dict[str, Any]]
    ) -> Callable[..., str]:
        """Trả về predict_fn cho ``mlflow.genai.evaluate``.

        ``mlflow.genai.evaluate`` gọi predict_fn với các key trong ``inputs``
        của từng record (ở đây là ``question`` / ``question_context``).
        """

        @mlflow.trace
        def predict(question: str, question_context: str = "") -> str:
            self._throttle()
            # API key: ưu tiên giá trị trong config, nếu không có thì đọc từ
            # env var có tên do config chỉ định (api_key_env, vd GCP_KEY).
            api_key = self.input_data.get("api_key") or os.environ.get(
                self.input_data.get("api_key_env", "")
            )
            # Prompt Registry trả về template dạng chat: list message giữ nguyên role
            # -> dùng trực tiếp làm messages, thêm 1 user message chứa câu hỏi/context.
            messages = [
                *prompt_template,
                {
                    "role": "user",
                    "content": f"Question: {question}\nContext: {question_context}",
                },
            ]
            for attempt in range(_MAX_RETRIES + 1):
                try:
                    response = completion(
                        model=self.input_data.get("model_name"),
                        api_base=self.input_data.get("base_url"),
                        api_key=api_key,
                        messages=messages,
                    )
                    return response.choices[0].message.content
                except RateLimitError:
                    # Bị 429: chờ backoff rồi thử lại; hết lượt thì bỏ cuộc.
                    if attempt == _MAX_RETRIES:
                        raise
                    time.sleep(_MIN_REQUEST_INTERVAL_S * (2**attempt))

        return predict

    def run(self, data: Any, prompt_templates: dict[int, Any]) -> dict[str, Any]:
        """Chạy ``mlflow.genai.evaluate`` cho từng prompt version.

        ``data`` là evaluation dataset (MLflow GenAI). ``prompt_templates`` là
        map version -> template prompt tương ứng.
        """
        results: dict[str, Any] = {}
        model_name = self.input_data.get("model_name")

        for prompt_version in self.prompt_versions:
            prompt_template = prompt_templates[prompt_version]
            with mlflow.start_run(run_name=f"{model_name}__v{prompt_version}"):
                mlflow.log_param("model", model_name)
                mlflow.log_param("prompt_version", prompt_version)

                eval_result = mlflow.genai.evaluate(
                    data=data,
                    predict_fn=self.make_predict_fn(prompt_template),
                    scorers=self.scorers,
                )
                # mlflow.genai.evaluate đã tự log aggregated metrics vào run đang active,
                # không cần log_metrics thủ công (tránh trùng lặp).
                metrics = eval_result.metrics
                print(f"[{model_name}] v{prompt_version}: {metrics}")
                results[f"v{prompt_version}"] = metrics

        return results
