"""ex06: dataclass (C#의 record와 비슷하다)."""
from dataclasses import dataclass


@dataclass(frozen=True)
class Measurement:
    """측정값 하나. frozen=True라서 만든 뒤에는 값을 바꿀 수 없다.

    TODO: 아래 필드 4개를 선언하세요.  lot_id: str / wafer: int / site: int / cd_nm: float
    """

    def is_in_spec(self, lsl: float, usl: float) -> bool:
        raise NotImplementedError("TODO")

    @classmethod
    def from_row(cls, row: dict[str, str]) -> "Measurement":
        """{"LOT": "L1", "WAFER": "03", "SITE": "5", "CD_NM": "45.2"} → Measurement("L1", 3, 5, 45.2)"""
        raise NotImplementedError("TODO")
