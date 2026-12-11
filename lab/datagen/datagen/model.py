"""가상 팹의 기준 정보: 장비, 레시피, 로트 계획."""
from __future__ import annotations

import random
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta

CD_TOOLS = ["CDSEM-01", "CDSEM-02"]
INSP_TOOLS = ["INSP-01", "INSP-02"]
LOTS_PER_DAY = 3
WAFERS_PER_LOT = 25
MEASURED_WAFERS_PER_LOT = 5


@dataclass(frozen=True)
class Recipe:
    recipe_id: str
    layer: str
    target_cd_nm: float
    lsl_nm: float
    usl_nm: float


RECIPES = [
    Recipe("CD_M1_45NM", "M1", 45.0, 42.0, 48.0),
    Recipe("CD_GATE_28NM", "GATE", 28.0, 26.0, 30.0),
]
PRODUCTS = ["DRAM-A", "NAND-B"]
TOOL_BIAS_NM = {"CDSEM-01": 0.0, "CDSEM-02": 0.4}

# 웨이퍼 위 측정 사이트 9곳: 중심 1 + 반지름 50mm 4곳 + 반지름 100mm 4곳
SITES = [(0.0, 0.0), (50.0, 0.0), (0.0, 50.0), (-50.0, 0.0), (0.0, -50.0),
         (100.0, 0.0), (0.0, 100.0), (-100.0, 0.0), (0.0, -100.0)]


@dataclass(frozen=True)
class LotPlan:
    day: date
    lot_id: str
    product: str
    recipe: Recipe
    cd_tool: str
    insp_tool: str
    measured_wafers: tuple[int, ...]
    start_at: datetime


def plan_lots(start: date, days: int, seed: int) -> list[LotPlan]:
    """날짜별로 로트 3개씩, 어떤 장비에서 어떤 웨이퍼를 측정할지 정한다."""
    rng = random.Random(seed)
    plans: list[LotPlan] = []
    for d in range(days):
        day = start + timedelta(days=d)
        for n in range(LOTS_PER_DAY):
            recipe = RECIPES[n % len(RECIPES)]
            wafers = tuple(sorted(rng.sample(range(1, WAFERS_PER_LOT + 1), MEASURED_WAFERS_PER_LOT)))
            plans.append(LotPlan(
                day=day,
                lot_id=f"L{day:%Y%m%d}{n + 1:02d}",
                product=PRODUCTS[n % len(PRODUCTS)],
                recipe=recipe,
                cd_tool=CD_TOOLS[(d + n) % len(CD_TOOLS)],
                insp_tool=INSP_TOOLS[(d + n + 1) % len(INSP_TOOLS)],
                measured_wafers=wafers,
                start_at=datetime.combine(day, time(6 + n * 4, 0)),
            ))
    return plans
