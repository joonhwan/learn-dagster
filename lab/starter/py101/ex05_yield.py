"""ex05: yield와 제너레이터 (C#의 yield return과 같다)."""
from collections.abc import Iterable, Iterator


def iter_defects(lines: Iterable[str]) -> Iterator[tuple[int, float, float, float, str]]:
    """KLARF 비슷한 줄 목록에서 DefectList와 ";" 사이의 결함 줄을 하나씩 돌려준다.

    "1 10.0 -5.0 0.12 PARTICLE" → (1, 10.0, -5.0, 0.12, "PARTICLE")
    힌트: 리스트를 만들어 return 하지 말고, 한 줄 처리할 때마다 yield 한다.
    """
    raise NotImplementedError("TODO")
    yield  # 이 줄이 있어야 제너레이터 함수가 된다(TODO를 채우면 지워도 됨)
