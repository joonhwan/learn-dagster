"""ex07: 키워드 전용 인자와 **kwargs. fablab 코드의 **SILVER 같은 패턴을 이해하려고 연습한다."""


def asset_options(group_name: str, *, kinds: set[str] | None = None, **extra) -> dict:
    """asset 옵션 dict를 만든다.

    - group_name: 위치로 받는다
    - kinds: * 뒤에 있으므로 키워드로만 받는다. 없으면 {"iceberg"}
    - 그 밖의 키워드 인자(**extra)는 그대로 합친다
    """
    return {"group_name": group_name, "kinds": kinds or {"iceberg"}, **extra}
