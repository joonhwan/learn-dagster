"""명령행 사용법

    python -m datagen generate [--start 2026-12-01] [--days 7] [--seed 42] [--anomalies] [--out /lab/drop]
    python -m datagen seed-mes [--start 2026-12-01] [--days 7] [--seed 42]
    python -m datagen drip [--staging /lab/staging] [--interval 5] [--limit N]
    python -m datagen reset [--out /lab/drop]
"""
from __future__ import annotations

import argparse
import os
import shutil
from datetime import date
from pathlib import Path

from . import drip, generate_files, seed_mes


def _dsn() -> str:
    e = os.environ
    return (f"host={e.get('MES_HOST', 'localhost')} port={e.get('MES_PORT', '5432')} dbname={e.get('MES_DB', 'mes')} "
            f"user={e.get('MES_USER', 'fab')} password={e.get('MES_PASSWORD', 'fab')}")


def main() -> None:
    drop_default = os.environ.get("FABLAB_DROP_DIR", "/lab/drop")
    parser = argparse.ArgumentParser(prog="datagen", description="가상 반도체 팹 데이터 생성기")
    sub = parser.add_subparsers(dest="cmd", required=True)

    def add_common(p):
        p.add_argument("--start", type=date.fromisoformat, default=date(2026, 12, 1))
        p.add_argument("--days", type=int, default=7)
        p.add_argument("--seed", type=int, default=42)

    g = sub.add_parser("generate", help="측정 파일 만들기")
    add_common(g)
    g.add_argument("--anomalies", action="store_true", help="이상 데이터 섞기")
    g.add_argument("--out", type=Path, default=Path(drop_default))
    m = sub.add_parser("seed-mes", help="MES DB 채우기")
    add_common(m)
    d = sub.add_parser("drip", help="staging의 파일을 drop으로 하나씩 옮기기")
    d.add_argument("--staging", type=Path, default=Path("/lab/staging"))
    d.add_argument("--out", type=Path, default=Path(drop_default))
    d.add_argument("--interval", type=float, default=5.0)
    d.add_argument("--limit", type=int)
    r = sub.add_parser("reset", help="drop 폴더 비우기")
    r.add_argument("--out", type=Path, default=Path(drop_default))
    args = parser.parse_args()

    if args.cmd == "generate":
        paths = generate_files(args.out, args.start, args.days, args.seed, args.anomalies)
        print(f"파일 {len(paths)}개를 만들었습니다 → {args.out}")
    elif args.cmd == "seed-mes":
        seed_mes(_dsn(), args.start, args.days, args.seed)
        print(f"MES 테이블을 채웠습니다 ({args.start}부터 {args.days}일)")
    elif args.cmd == "drip":
        n = drip(args.staging, args.out, args.interval, args.limit)
        print(f"파일 {n}개를 옮겼습니다")
    elif args.cmd == "reset":
        for child in args.out.iterdir():
            if child.name == ".gitkeep":
                continue
            shutil.rmtree(child) if child.is_dir() else child.unlink()
        print(f"{args.out}를 비웠습니다")


if __name__ == "__main__":
    main()
