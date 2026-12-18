from dataclasses import dataclass
from typing import Any, Optional


@dataclass
class SilverDatabricksEmbeddingConfig:
    """
        Configuration for Databricks Silver Embedding ETL job
    """
    extractor: Any
    transform: Optional[Any] = None
    loader: Optional[Any] = None
