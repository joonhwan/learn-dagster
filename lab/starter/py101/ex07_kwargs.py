"""ex07: 키워드 전용 인자와 **kwargs. fablab 코드의 **SILVER 같은 패턴을 이해하려고 연습한다."""


def asset_options(group_name, kinds=None, **extra) -> dict:
    """asset 옵션 dict를 만든다.

    조건
      - group_name 은 위치 인자로 받는다
      - kinds 는 키워드로만 받는다 → 시그니처에 * 를 넣는다:  (group_name, *, kinds=None, **extra)
      - kinds가 없으면 {"iceberg"}
      - 그 밖의 키워드 인자(**extra)는 결과 dict에 그대로 합친다:  {..., **extra}

    asset_options("silver", owners=["team:fab-data"])
      → {"group_name": "silver", "kinds": {"iceberg"}, "owners": ["team:fab-data"]}
    """
    raise NotImplementedError("TODO")
