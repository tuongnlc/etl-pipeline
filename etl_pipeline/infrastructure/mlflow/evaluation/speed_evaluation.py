"""Benchmark tốc độ (latency) của prompt."""

from __future__ import annotations

import os
import time
from typing import Any

import mlflow
import numpy as np
from litellm import RateLimitError, completion

# Free tier Google AI Studio giới hạn 15 request/phút/model -> tối thiểu 4s giữa 2 request.
_MIN_REQUEST_INTERVAL_S = 60 / 15
# Số lần thử lại khi bị 429 trước khi bỏ cuộc.
_MAX_RETRIES = 3


class PromptSpeedBenchmark:
    """
        PromptSpeedBenchmark: đo tốc độ (latency) của một prompt.

        - ``input_data`` là các tham số tĩnh (config) truyền vào mỗi lần gọi:
          ``model_name``, ``api_key``, ``base_url``, ``prompt_template``.
          Lưu ý ``model_name`` phải kèm provider prefix (vd ``gemini/...``).
        - ``question`` / ``question_context`` lấy từ evaluation dataset.
    """

    def __init__(
        self,
        input_data: dict[str, Any],
        evaluation_type: str,
        prompt_versions: list[int],
        repeat: int = 5,
    ) -> None:
        self.input_data = input_data
        self.evaluation_type = evaluation_type
        self.prompt_versions = prompt_versions
        self.repeat = repeat
        # Mốc thời gian request gần nhất, dùng để throttle tốc độ gọi.
        self._last_request_ts = 0.0

    @mlflow.trace
    def make_predict_fn(
        self,
        question: str,
        question_context: str,
        prompt_template: list[dict[str, Any]],
    ) -> tuple[float, Exception | None]:
        """Gọi model một lần, trả về (latency_ms, lỗi nếu có).

        Model đôi khi raise nên vẫn đo latency và ghi nhận lỗi thay vì
        làm chết cả benchmark.
        """
        # Chờ đủ khoảng cách giữa 2 request; không tính vào latency đo được.
        self._throttle()
        start_time = time.perf_counter()
        error: Exception | None = None
        try:
            # API key: ưu tiên giá trị trong config, nếu không có thì đọc từ
            # env var có tên do config chỉ định (api_key_env, vd GCP_KEY).
            api_key = self.input_data.get("api_key") or os.environ.get(
                self.input_data.get("api_key_env", "")
            )
            # Prompt Registry trả về template dạng chat: list message giữ nguyên role
            # -> dùng trực tiếp làm messages, thêm 1 user message chứa câu hỏi/context.
            # (Không nhét list vào content vì litellm sẽ lỗi KeyError: 'type'.)
            messages = [
                *prompt_template,
                {
                    "role": "user",
                    "content": f"Question: {question}\nContext: {question_context}",
                },
            ]
            for attempt in range(_MAX_RETRIES + 1):
                try:
                    completion(
                        model=self.input_data.get("model_name"),
                        api_base=self.input_data.get("base_url"),
                        api_key=api_key,
                        messages=messages,
                    )
                    break
                except RateLimitError:
                    # Bị 429: chờ backoff rồi thử lại; hết lượt thì bỏ cuộc.
                    if attempt == _MAX_RETRIES:
                        raise
                    time.sleep(_MIN_REQUEST_INTERVAL_S * (2**attempt))
        except Exception as exc:  # noqa: BLE001 - benchmark cần bắt mọi lỗi để tiếp tục
            error = exc
            if isinstance(exc, RateLimitError):
                raise exc
        return (time.perf_counter() - start_time) * 1000, error

    def _throttle(self) -> None:
        """Chờ để đảm bảo khoảng cách tối thiểu giữa 2 request (tránh vượt RPM)."""
        wait = _MIN_REQUEST_INTERVAL_S - (time.perf_counter() - self._last_request_ts)
        if wait > 0:
            time.sleep(wait)
        self._last_request_ts = time.perf_counter()

    def run(self, data: Any, prompt_templates: dict[int, Any]) -> dict[str, Any]:
        """Đo latency qua ``repeat`` lần cho từng prompt version.

        ``data`` là evaluation dataset (MLflow GenAI). Input (``question``,
        ``question_context``) lấy từ từng record trong dataset.
        ``prompt_templates`` là map version -> template prompt tương ứng.
        """
        results: dict[str, Any] = {}

        if self.evaluation_type == "speed":
            # Records được fetch lazily -> dùng to_df() để load vào DataFrame.
            records = data.to_df().to_dict("records") #convert data to records to put into llm
            model_name = self.input_data.get("model_name")

            for prompt_version in self.prompt_versions:
                prompt_template = prompt_templates[prompt_version]
                with mlflow.start_run(
                    run_name=f"{model_name}__v{prompt_version}"
                ):
                    mlflow.log_param("model", model_name)
                    mlflow.log_param("prompt_version", prompt_version)
                    mlflow.log_param("repeat", self.repeat)

                    latency_list: list[float] = []
                    error_count = 0

                    for record in records:
                        inputs = record.get("inputs", {})
                        question = inputs.get("question")
                        question_context = inputs.get("question_context", "")

                        # Warm-up 1 lần để tránh độ trễ kết nối ban đầu.
                        self.make_predict_fn(question, question_context, prompt_template)

                        for i in range(self.repeat):
                            latency_ms, error = self.make_predict_fn(
                                question, question_context, prompt_template
                            )
                            latency_list.append(latency_ms)
                            if error is not None:
                                error_count += 1
                                print(
                                    f"[{model_name}] v{prompt_version} lần {i + 1}: "
                                    f"{latency_ms:.1f} ms | LỖI: {error}"
                                )
                            else:
                                print(
                                    f"[{model_name}] v{prompt_version} lần {i + 1}: "
                                    f"{latency_ms:.1f} ms"
                                )

                    mlflow.log_metric("avg_latency_ms", float(np.mean(latency_list)))
                    mlflow.log_metric("p95_latency_ms", float(np.percentile(latency_list, 95)))
                    mlflow.log_metric("min_latency_ms", float(np.min(latency_list)))
                    mlflow.log_metric("max_latency_ms", float(np.max(latency_list)))
                    mlflow.log_metric("error_count", error_count)

                    print(
                        f"[{model_name}] v{prompt_version} "
                        f"avg={np.mean(latency_list):.1f} ms | "
                        f"p95={np.percentile(latency_list, 95):.1f} ms | "
                        f"lỗi={error_count}/{len(latency_list)}"
                    )

                    results[f"v{prompt_version}"] = {
                        "avg_latency_ms": float(np.mean(latency_list)),
                        "p95_latency_ms": float(np.percentile(latency_list, 95)),
                        "min_latency_ms": float(np.min(latency_list)),
                        "max_latency_ms": float(np.max(latency_list)),
                        "error_count": error_count,
                    }

        if self.evaluation_type == "model_comparision":
            # update later
            pass

        return results
