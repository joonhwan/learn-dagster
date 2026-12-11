"""staging 폴더의 파일을 drop 폴더로 하나씩 옮긴다(장비가 파일을 떨어뜨리는 상황 흉내)."""
from __future__ import annotations

import shutil
import time
from pathlib import Path


def drip(staging: Path, drop: Path, interval: float = 5.0, limit: int | None = None) -> int:
    files = sorted(p for p in Path(staging).rglob("*") if p.is_file())
    if limit is not None:
        files = files[:limit]
    for i, src in enumerate(files, start=1):
        dst = Path(drop) / src.relative_to(staging)
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.move(src, dst)
        print(f"[{i}/{len(files)}] {dst.relative_to(drop)}", flush=True)
        if i < len(files):
            time.sleep(interval)
    return len(files)
