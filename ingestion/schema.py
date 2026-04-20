from dataclasses import dataclass

@dataclass
class HealthRecord:
    country: str
    year: int
    indicator: str
    value: float
