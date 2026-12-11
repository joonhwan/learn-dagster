"""10장: 측정 파일 수집기 Component."""
from pathlib import Path

import dagster as dg
from helpers import key, load_defs


def test_component_class_exists(lab_env):
    from fablab.components.measurement_ingest import MeasurementFileIngest

    assert issubclass(MeasurementFileIngest, dg.Component)


def test_bronze_file_assets_are_declared_in_yaml(lab_env):
    import fablab

    defs_dir = Path(fablab.__file__).parent / "defs"
    yamls = list(defs_dir.rglob("defs.yaml"))
    types = [p.read_text(encoding="utf-8") for p in yamls]
    assert sum("MeasurementFileIngest" in t for t in types) >= 2, "defs.yaml 두 개(cdsem, inspection)가 필요합니다"
    assert not (defs_dir / "bronze" / "measurements.py").exists(), "Python으로 쓴 Bronze asset은 지워야 합니다"


def test_component_assets_keep_checks(lab_env):
    defs = load_defs()
    for k, check in [("bronze/cd_measurements", "cd_values_present"), ("bronze/defects", "defect_class_present")]:
        names = {c.name for c in defs.resolve_assets_def(key(k)).check_specs}
        assert check in names, k
