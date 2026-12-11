"""ex03: 데코레이터 직접 만들기."""
import functools
import time


def timed(func):
    """함수 실행 시간을 재서 wrapper.last_elapsed(초)에 남기는 데코레이터."""

    @functools.wraps(func)  # 원래 함수의 이름과 docstring을 그대로 유지한다
    def wrapper(*args, **kwargs):
        start = time.perf_counter()
        try:
            return func(*args, **kwargs)
        finally:
            wrapper.last_elapsed = time.perf_counter() - start

    wrapper.last_elapsed = None
    return wrapper


def tagged(**tags):
    """인자를 받는 데코레이터(데코레이터 팩토리). @dg.asset(group_name=...)과 같은 모양이다."""

    def decorator(func):
        func.tags = dict(tags)
        return func

    return decorator
