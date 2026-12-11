"""ex04: with 문과 컨텍스트 매니저."""
import time
from pathlib import Path


class Stopwatch:
    """with 블록이 걸린 시간을 elapsed(초)에 남긴다. 예외가 나도 기록한다."""

    def __init__(self):
        self.elapsed: float | None = None

    def __enter__(self):
        self._start = time.perf_counter()
        return self

    def __exit__(self, exc_type, exc, tb):
        self.elapsed = time.perf_counter() - self._start
        return False  # 예외를 삼키지 않고 그대로 올려 보낸다


def count_data_lines(path: Path) -> int:
    """CD 파일에서 헤더(#)와 컬럼 이름 줄, 빈 줄을 뺀 데이터 줄 수를 센다."""
    with open(path, encoding="utf-8") as f:
        lines = [line.strip() for line in f if line.strip() and not line.startswith("#")]
    return len(lines) - 1  # 첫 줄은 컬럼 이름
