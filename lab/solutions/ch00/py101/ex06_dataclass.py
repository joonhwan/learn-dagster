"""ex06: dataclass (C#의 record와 비슷하다)."""
from dataclasses import dataclass


@dataclass(frozen=True)
class Measurement:
    lot_id: str
    wafer: int
    site: int
    cd_nm: float

    def is_in_spec(self, lsl: float, usl: float) -> bool:
        return lsl <= self.cd_nm <= usl

    @classmethod
    def from_row(cls, row: dict[str, str]) -> "Measurement":
        """문자열 dict(CSV 한 줄)를 타입이 맞는 Measurement로 바꾼다."""
        return cls(lot_id=row["LOT"], wafer=int(row["WAFER"]), site=int(row["SITE"]), cd_nm=float(row["CD_NM"]))
