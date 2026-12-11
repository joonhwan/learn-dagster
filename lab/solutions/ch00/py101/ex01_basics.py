"""ex01: 리스트, f-string, 리스트 컴프리헨션."""


def mean_cd(values: list[float | None]) -> float:
    """None(결측)을 빼고 평균을 구한다."""
    present = [v for v in values if v is not None]
    return sum(present) / len(present)


def wafer_label(lot_id: str, wafer: int) -> str:
    """("L2026120101", 3) → "L2026120101-W03" """
    return f"{lot_id}-W{wafer:02d}"


def in_spec_flags(values: list[float], lsl: float, usl: float) -> list[bool]:
    """값마다 스펙(lsl 이상, usl 이하) 안에 있는지 True/False 목록으로 돌려준다."""
    return [lsl <= v <= usl for v in values]
