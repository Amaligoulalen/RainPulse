"""Validated configuration for a single scientific product."""
from dataclasses import dataclass
from datetime import date
from pathlib import Path
import tomllib


@dataclass(frozen=True)
class Config:
    """Bounding coordinates refer to grid cell centres in decimal degrees."""

    product: str
    version: str
    start_date: date
    end_date: date
    bbox: list[float]
    spatial_stride: int
    temporal_minutes: int
    batch_size: int
    max_granules: int
    replay_speed: float

    @classmethod
    def load(cls, path: Path) -> "Config":
        """Read TOML and reject unverified product layouts."""
        with path.open("rb") as stream:
            return cls(**tomllib.load(stream))

    def __post_init__(self) -> None:
        if (self.product, self.version) != ("GPM_3IMERGHH", "07"):
            raise ValueError("Only GPM_3IMERGHH V07 is currently verified")
        if type(self.start_date) is not date or type(self.end_date) is not date or self.start_date > self.end_date:
            raise ValueError("Expected ordered TOML dates")
        west, south, east, north = self.bbox
        if not (-180 <= west < east <= 180 and -90 <= south < north <= 90):
            raise ValueError("Invalid west, south, east, north bounds")
        for value in (self.spatial_stride, self.temporal_minutes, self.batch_size, self.max_granules):
            if type(value) is not int or value < 0:
                raise ValueError("Expected non-negative integer settings")
        if not self.spatial_stride or not self.batch_size or self.replay_speed <= 0:
            raise ValueError("Stride, batch size and replay speed must be positive")
        if not self.temporal_minutes or self.temporal_minutes % 30:
            raise ValueError("Sampling interval must be a positive multiple of 30 minutes")
