"""ex04: with 문과 컨텍스트 매니저 (C#의 using과 비슷하다)."""
import time
from pathlib import Path


class Stopwatch:
    """with 블록이 걸린 시간을 elapsed(초)에 남긴다. 예외가 나도 기록한다.

        with Stopwatch() as sw:
            ...
        print(sw.elapsed)

    힌트: with 블록에 들어갈 때 __enter__, 나올 때(예외가 나도) __exit__ 가 불린다.
    """

    def __init__(self):
        self.elapsed: float | None = None

    def __enter__(self):
        raise NotImplementedError("TODO: 시작 시각을 기록하고 self를 돌려준다")

    def __exit__(self, exc_type, exc, tb):
        raise NotImplementedError("TODO: elapsed를 계산하고 False를 돌려준다(예외를 삼키지 않음)")


def count_data_lines(path: Path) -> int:
    """CD 파일에서 헤더(#)와 컬럼 이름 줄, 빈 줄을 뺀 데이터 줄 수를 센다.

    힌트: with open(path, encoding="utf-8") as f: 로 열면 블록이 끝날 때 파일이 자동으로 닫힌다.
    """
    raise NotImplementedError("TODO")
