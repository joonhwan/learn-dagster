"""1장: 실습 환경과 샘플 asset."""
from helpers import load_defs, run


def test_hello_fab_materializes(lab_env):
    defs = load_defs()
    result = run(defs, ["hello_fab"])
    assert result.success
    assert "환영" in result.asset_value("hello_fab")
