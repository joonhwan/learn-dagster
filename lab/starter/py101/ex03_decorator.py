"""ex03: 데코레이터 직접 만들기.

@timed 를 함수 위에 붙이면 Python은 이렇게 바꿔 실행한다:  slow_add = timed(slow_add)
즉 데코레이터는 "함수를 받아서 (보통은 감싼) 함수를 돌려주는 함수"다.
"""
import functools
import time


def timed(func):
    """함수 실행 시간을 재서 wrapper.last_elapsed(초)에 남기는 데코레이터.

    조건
      - 원래 함수의 반환값을 그대로 돌려준다
      - 원래 함수의 이름(__name__)과 docstring을 유지한다 → @functools.wraps(func)
      - 실행할 때마다 wrapper.last_elapsed 를 갱신한다 (time.perf_counter() 사용)
    """

    @functools.wraps(func)
    def wrapper(*args, **kwargs):
        raise NotImplementedError("TODO")

    wrapper.last_elapsed = None
    return wrapper


def tagged(**tags):
    """인자를 받는 데코레이터(데코레이터 팩토리). @dg.asset(group_name=...)과 같은 모양이다.

    @tagged(layer="silver") 는  build = tagged(layer="silver")(build)  로 바뀐다.
    조건: 함수에 func.tags = {...} 속성을 붙이고, 함수 자체는 그대로 돌려준다.
    """
    raise NotImplementedError("TODO")
