import os
from typing import List, Optional, Tuple

import pyarrow as pa
from pyspark import TaskContext
from pyspark.sql import DataFrame
from pyspark.sql.types import ArrayType, DoubleType, StructField

from etl_pipeline.infrastructure.spark.etl.transform.text_processing.embedded_factory import GoogleGeminiEmbedding
from etl_pipeline.templates.etl.transform.base import TransformStep


class TextEmbedding(TransformStep):
    """
        Bản Spark của TextEmbedding.

        Embed từng batch của Spark DataFrame bằng `GoogleGeminiEmbedding` (gọi
        qua LiteLLM) rồi ghi vector vào `output_column`. Dùng `mapInArrow`
        (pyarrow) nên không cần pandas.

        Ví dụ khai báo trong transform_steps:
            - kind: etl_pipeline.infrastructure.spark.etl.transform.embedding.TextEmbedding
              spec:
                model: gemini-embedding-2
                text_column: newspaper_summary
                output_column: dense_vector_embedded
    """

    def __init__(
        self,
        model: str = "gemini-embedding-2",
        task_type_documents: Optional[str] = None,
        task_type_query: Optional[str] = None,
        output_dimensionality: int = 768,
        batch_size: int = 10,
        text_column: str = "chunk_content",
        output_column: str = "dense_vector_embedded",
        api_key: Optional[str] = None,
        api_keys: Optional[List[str]] = None,
        api_key_names: Optional[List[str]] = None,
        num_partitions: int = 3,
    ) -> None:
        self.model = model
        self.task_type_documents = task_type_documents
        self.task_type_query = task_type_query
        self.output_dimensionality = output_dimensionality
        self.batch_size = batch_size
        self.text_column = text_column
        self.output_column = output_column
        self.api_key = api_key
        self.api_keys = api_keys
        self.api_key_names = api_key_names
        self.num_partitions = num_partitions

    def _resolve_api_key_entries(self) -> List[Tuple[str, str]]:
        """
        Trả về danh sách (name, key); `name` chỉ dùng để log khi key bị lỗi.

        Nguồn key theo thứ tự ưu tiên: `api_keys`/`api_key` (constructor) →
        env `GEMINI_API_KEY_1, _2, _3...` → env `GEMINI_API_KEYS` (dấu phẩy)
        → env `GEMINI_API_KEY` đơn.
        Tên lấy từ `api_key_names` hoặc env `GEMINI_API_KEY_NAMES` (dấu phẩy),
        map theo index; thiếu thì đặt mặc định key_1, key_2...
        """
        if self.api_keys:
            keys = [k for k in self.api_keys if k]
        elif self.api_key:
            keys = [self.api_key]
        else:
            keys = []
            index = 1
            while True:
                value = os.environ.get(f"GEMINI_API_KEY_{index}")
                if not value:
                    break
                keys.append(value)
                index += 1
            if not keys:
                joined = os.environ.get("GEMINI_API_KEYS")
                if joined:
                    keys = [k.strip() for k in joined.split(",") if k.strip()]
                else:
                    single = os.environ.get("GEMINI_API_KEY")
                    keys = [single] if single else []

        # Tên tương ứng: từ self.api_key_names hoặc env, bù thêm nếu thiếu.
        names = list(self.api_key_names or [])
        if not names:
            env_names = os.environ.get("GEMINI_API_KEY_NAMES")
            if env_names:
                names = [n.strip() for n in env_names.split(",") if n.strip()]
        for i in range(len(names), len(keys)):
            names.append(f"key_{i + 1}")

        return list(zip(names[: len(keys)], keys))

    def transform(self, df: DataFrame, **kwargs) -> DataFrame:
        text_column = self.text_column
        output_column = self.output_column
        # Đọc api key ở task process (driver) rồi truyền tường minh xuống worker,
        # vì env var không có sẵn ở Spark execution logic.
        api_key_entries = self._resolve_api_key_entries()
        if not api_key_entries:
            raise ValueError(
                "Chưa có api key cho TextEmbedding: set GEMINI_API_KEY_1..N "
                "/ GEMINI_API_KEYS / GEMINI_API_KEY hoặc truyền api_keys."
            )
        model = self.model
        task_type_documents = self.task_type_documents
        task_type_query = self.task_type_query
        output_dimensionality = self.output_dimensionality
        batch_size = self.batch_size
        num_partitions = self.num_partitions

        # Chia thành num_partitions partition, mỗi partition chạy 1 Spark task
        # song song. Mỗi task dùng một api-key riêng (theo partitionId) để
        # không dồn chung một key → tránh vượt rate limit/quota của Gemini.
        # repartition(N) đã rải row round-robin vào N partition đều nhau nên
        # không cần split thủ công.
        df = df.repartition(num_partitions)

        vector_type = pa.list_(pa.float64())
        vector_field = pa.field(output_column, vector_type)

        def embed_batch(batches):
            # mapInArrow chạy 1 worker cho mỗi partition; lấy partitionId để
            # chọn api-key tương ứng cho task này.
            partition_id = TaskContext.get().partitionId()
            key_index = partition_id % len(api_key_entries)
            api_key_name, api_key = api_key_entries[key_index]

            # Mỗi batch dựng một embedder riêng (tương tự việc split rồi embed
            # từng phần ở bản polars) và embed theo lô.
            embedder = GoogleGeminiEmbedding(
                api_key=api_key,
                model=model,
                output_dimensionality=output_dimensionality,
                batch_size=batch_size,
                task_type_documents=task_type_documents,
                task_type_query=task_type_query,
            )
            for batch in batches:
                texts = ["" if v is None else str(v) for v in batch.column(text_column).to_pylist()]
                try:
                    vectors = embedder.embed_documents(texts)
                except Exception as e:
                    # Chỉ log tên api-key đang lỗi, không log nội dung key.
                    print(
                        f"[TextEmbedding][ERROR] api_key_name={api_key_name} "
                        f"partition_id={partition_id} error={e!r}"
                    )
                    raise
                arrays = [batch.column(i) for i in range(batch.num_columns)]
                arrays.append(pa.array(vectors, type=vector_type))
                yield pa.RecordBatch.from_arrays(
                    arrays, schema=batch.schema.append(vector_field)
                )

        # Schema đầu ra = schema đầu vào + cột vector embedding.
        output_schema = df.schema.add(
            StructField(output_column, ArrayType(DoubleType()), True)
        )
        return df.mapInArrow(embed_batch, schema=output_schema)
