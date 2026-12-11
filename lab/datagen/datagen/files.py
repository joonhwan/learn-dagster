"""장비가 떨어뜨리는 측정 파일(CD 계측 CSV, KLARF 비슷한 결함 파일)을 만든다."""
from __future__ import annotations

import math
import random
import shutil
from datetime import date, timedelta
from pathlib import Path

from .model import SITES, TOOL_BIAS_NM, LotPlan, plan_lots

DEFECT_CLASSES = ["PARTICLE", "SCRATCH", "PATTERN", "RESIDUE"]


def cd_path(root: Path, plan: LotPlan, wafer: int) -> Path:
    return root / "cdsem" / plan.cd_tool / f"{plan.day:%Y-%m-%d}" / f"{plan.lot_id}_W{wafer:02d}.csv"


def klarf_path(root: Path, plan: LotPlan, wafer: int) -> Path:
    return root / "inspection" / plan.insp_tool / f"{plan.day:%Y-%m-%d}" / f"{plan.lot_id}_W{wafer:02d}.klarf"


def _cd_text(plan: LotPlan, wafer: int, rng: random.Random, measured_at, broken: str | None) -> str:
    wafer_offset = rng.gauss(0, 0.3)
    lines = [
        f"# TOOL={plan.cd_tool}",
        f"# RECIPE={plan.recipe.recipe_id}",
        f"# LOT={plan.lot_id}",
        f"# WAFER={wafer:02d}",
        f"# MEASURED_AT={measured_at:%Y-%m-%dT%H:%M:%S}",
        "SITE,X_MM,Y_MM,CD_NM",
    ]
    for i, (x, y) in enumerate(SITES, start=1):
        radius = math.hypot(x, y)
        cd = (plan.recipe.target_cd_nm + TOOL_BIAS_NM[plan.cd_tool] + wafer_offset
              + 0.006 * radius + rng.gauss(0, 0.35))
        value = f"{cd:.2f}"
        if broken == "missing" and i == 5:
            value = ""
        if broken == "out_of_spec" and i in (6, 7):
            value = f"{plan.recipe.target_cd_nm + 20 + rng.random():.2f}"
        lines.append(f"{i},{x:.1f},{y:.1f},{value}")
    return "\n".join(lines) + "\n"


def _klarf_text(plan: LotPlan, wafer: int, rng: random.Random, inspected_at) -> str:
    n_defects = max(0, int(rng.gauss(8, 4)))
    lines = [
        "FileVersion 1 1;",
        f"ToolId {plan.insp_tool};",
        f"LotId {plan.lot_id};",
        f"WaferId {wafer:02d};",
        f"ResultTimestamp {inspected_at:%Y-%m-%d %H:%M:%S};",
        "DefectRecordSpec 5 DEFECTID XREL YREL SIZE_UM CLASS ;",
        "DefectList",
    ]
    for i in range(1, n_defects + 1):
        r = 150_000 * math.sqrt(rng.random())  # 반지름 150mm 웨이퍼 안, 단위 um
        theta = rng.uniform(0, 2 * math.pi)
        size = round(rng.lognormvariate(-1.5, 0.6), 3)
        lines.append(f"{i} {r * math.cos(theta):.1f} {r * math.sin(theta):.1f} {size} {rng.choice(DEFECT_CLASSES)}")
    lines += [";", "EndOfFile;"]
    return "\n".join(lines) + "\n"


def _write(path: Path, text: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8", newline="\n")
    return path


def generate_files(out_dir: Path, start: date, days: int, seed: int = 42, anomalies: bool = False) -> list[Path]:
    """측정 파일을 만들어 out_dir 아래에 쓰고, 만든 파일 경로를 정렬해서 돌려준다.

    anomalies=True면 날짜마다 이상 데이터를 섞는다:
      - CD 값 하나가 빈 값(결측)인 파일
      - 스펙을 크게 벗어난 CD 값이 있는 파일
      - 같은 내용을 다른 이름(_rescan)으로 다시 떨어뜨린 중복 파일
      - 측정 시각이 하루 전인데 오늘 폴더에 늦게 도착한 파일
    """
    out_dir = Path(out_dir)
    rng = random.Random(seed)
    written: list[Path] = []
    plans = plan_lots(start, days, seed)
    for day_index in range(days):
        day = start + timedelta(days=day_index)
        day_plans = [p for p in plans if p.day == day]
        targets = [(p, w) for p in day_plans for w in p.measured_wafers]
        broken = {}
        if anomalies:
            broken = {targets[0]: "missing", targets[1]: "out_of_spec", targets[2]: "late"}
        for plan, wafer in targets:
            kind = broken.get((plan, wafer))
            measured_at = plan.start_at + timedelta(minutes=10 * wafer)
            if kind == "late":
                measured_at -= timedelta(days=1)
            written.append(_write(cd_path(out_dir, plan, wafer),
                                  _cd_text(plan, wafer, rng, measured_at, kind)))
            inspected_at = plan.start_at + timedelta(hours=1, minutes=10 * wafer)
            written.append(_write(klarf_path(out_dir, plan, wafer),
                                  _klarf_text(plan, wafer, rng, inspected_at)))
        if anomalies:
            plan, wafer = targets[3]
            src = cd_path(out_dir, plan, wafer)
            dup = src.with_name(src.stem + "_rescan.csv")
            shutil.copyfile(src, dup)
            written.append(dup)
    return sorted(written)
