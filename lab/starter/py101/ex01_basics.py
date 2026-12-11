"""ex01: 리스트, f-string, 리스트 컴프리헨션."""


def mean_cd(values: list[float | None]) -> float:
    """None(결측)을 빼고 평균을 구한다.

    힌트: [v for v in values if ...] 로 걸러 낸 뒤 sum() / len()
    """
    raise NotImplementedError("TODO")


def wafer_label(lot_id: str, wafer: int) -> str:
    """("L2026120101", 3) → "L2026120101-W03"

    힌트: f-string에서 {wafer:02d} 는 "두 자리, 빈 자리는 0"이라는 뜻
    """
    raise NotImplementedError("TODO")


def in_spec_flags(values: list[float], lsl: float, usl: float) -> list[bool]:
    """값마다 스펙(lsl 이상, usl 이하) 안에 있는지 True/False 목록으로 돌려준다.

    힌트: Python은 lsl <= v <= usl 처럼 비교를 이어서 쓸 수 있다
    """
    raise NotImplementedError("TODO")
