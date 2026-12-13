"""Benchmark tốc độ (latency) của prompt."""

from __future__ import annotations

import time
from typing import Any, Callable

import numpy as np


class PromptSpeedBenchmark:
    """
        PromptSpeedBenchmark: đo tốc độ (latency) của một prompt.

        - ``predict_fn`` là hàm dự đoán (giống predict_fn dùng trong pipeline).
        - ``input_data`` là kwargs truyền vào predict_fn mỗi lần gọi.
    """

    def __init__(
        self,
        predict_fn: Callable[..., Any],
        input_data: dict[str, Any],
        repeat: int = 5,
    ) -> None:
        self.predict_fn = predict_fn
        self.input_data = input_data
        self.repeat = repeat

    def _single_call(self) -> tuple[float, Exception | None]:
        """Gọi predict_fn một lần, trả về (latency_ms, lỗi nếu có).

        Model đôi khi raise nên vẫn đo latency và ghi nhận lỗi thay vì
        làm chết cả benchmark.
        """
        start_time = time.perf_counter()
        error: Exception | None = None
        try:
            self.predict_fn(**self.input_data)
        except Exception as exc:  # noqa: BLE001 - benchmark cần bắt mọi lỗi để tiếp tục
            error = exc
        return (time.perf_counter() - start_time) * 1000, error

    def run(self) -> dict[str, Any]:
        """Đo latency qua ``repeat`` lần, trả về các thống kê tốc độ."""
        # Warm-up 1 lần để tránh độ trễ kết nối ban đầu.
        self._single_call()

        latencies: list[float] = []
        error_count = 0
        for _ in range(self.repeat):
            latency_ms, error = self._single_call()
            latencies.append(latency_ms)
            if error is not None:
                error_count += 1

        return {
            "avg_latency_ms": float(np.mean(latencies)),
            "p95_latency_ms": float(np.percentile(latencies, 95)),
            "min_latency_ms": float(np.min(latencies)),
            "max_latency_ms": float(np.max(latencies)),
            "error_count": error_count,
        }
