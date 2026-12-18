from abc import ABC, abstractmethod
from typing import List, Optional

import litellm


class Embeddings(ABC):
    """
        Interface tối thiểu cho embedder, thay cho langchain_core.Embeddings.
    """

    @abstractmethod
    def embed_documents(self, texts: List[str]) -> List[List[float]]:
        ...

    @abstractmethod
    def embed_query(self, text: str) -> List[float]:
        ...


class GoogleGeminiEmbedding(Embeddings):
    """
        Gemini embedding gọi qua LiteLLM (thay cho google-genai SDK).

        LiteLLM dùng tiền tố `gemini/` cho Google AI Studio (API key). Với path này,
        mỗi phần tử trong `input` trả về một vector riêng (index 0..N-1), giống
        OpenAI /embeddings. Tham số `dimensions` được LiteLLM map sang
        `outputDimensionality` của Gemini.
    """

    def __init__(
        self,
        api_key: str,
        model: str = "gemini-embedding-2",
        output_dimensionality: Optional[int] = 768,
        batch_size: int = 10,
        task_type_documents: Optional[str] = None,
        task_type_query: Optional[str] = None,
    ) -> None:
        self.api_key = api_key
        # LiteLLM cần tiền tố provider, tự thêm `gemini/` nếu chưa có.
        self.model = model if model.startswith("gemini/") else f"gemini/{model}"
        self.output_dimensionality = output_dimensionality
        self.batch_size = min(batch_size, 100)
        self.task_type_documents = task_type_documents
        self.task_type_query = task_type_query

    def _batched(self, texts: List[str]) -> List[List[str]]:
        return [
            texts[i : i + self.batch_size]
            for i in range(0, len(texts), self.batch_size)
        ]

    def _embed_batch(
        self, texts: List[str], task_type: Optional[str]
    ) -> List[List[float]]:
        request = {
            "model": self.model,
            "input": texts,
            "api_key": self.api_key,
            # Không retry: hết quota/rate limit thì fail ngay. Tắt luôn retry
            # nội bộ của LiteLLM để lỗi được ném ra tức thì.
            "num_retries": 0,
        }
        if self.output_dimensionality is not None:
            request["dimensions"] = self.output_dimensionality
        # task_type là provider-specific param. Chỉ gửi khi được set tường minh;
        # lưu ý trên path `gemini/` một số bản LiteLLM chưa convert sang `taskType`
        # (xem BerriAI/litellm#24190) nên mặc định để None cho an toàn.
        if task_type is not None:
            request["task_type"] = task_type

        response = litellm.embedding(**request)

        # Gemini trả về index 0..N-1; sort lại cho chắc chắn đúng thứ tự input.
        data = sorted(response.data, key=lambda item: getattr(item, "index", 0))
        return [list(item.embedding) for item in data]

    def embed_documents(self, texts: List[str]) -> List[List[float]]:
        """
            Embed nhiều document. Nhận list text, trả về list vector tương ứng.
        """
        normalized_texts = ["" if text is None else str(text) for text in texts]
        if not normalized_texts:
            return []

        all_embeddings: List[List[float]] = []
        for batch in self._batched(normalized_texts):
            all_embeddings.extend(self._embed_batch(batch, self.task_type_documents))

        return all_embeddings

    def embed_query(self, text: str) -> List[float]:
        normalized_text = "" if text is None else str(text)
        return self._embed_batch([normalized_text], self.task_type_query)[0]
