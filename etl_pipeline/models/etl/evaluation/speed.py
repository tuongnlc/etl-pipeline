from dataclasses import dataclass
from typing import Any


@dataclass
class SpeedConfig:
    """
        Configuration cho một kiểu evaluation: Speed (đo tốc độ gọi prompt).
    """
    predict: dict[str, Any]
    speed_repeat: int = 5
