"""ex05: yield와 제너레이터."""
from collections.abc import Iterable, Iterator


def iter_defects(lines: Iterable[str]) -> Iterator[tuple[int, float, float, float, str]]:
    """KLARF 비슷한 줄 목록에서 DefectList와 ";" 사이의 결함 줄을 하나씩 돌려준다."""
    inside = False
    for line in lines:
        line = line.strip()
        if line == "DefectList":
            inside = True
        elif inside and line.startswith(";"):
            return
        elif inside and line:
            defect_id, x, y, size, cls = line.split()
            yield int(defect_id), float(x), float(y), float(size), cls
