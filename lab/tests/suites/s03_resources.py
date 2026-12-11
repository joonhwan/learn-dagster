"""3장부터: resource(MES DB, drop 폴더)."""
import os

from helpers import load_defs


def test_resources_are_registered(lab_env):
    defs = load_defs()
    assert {"mes", "drop_zone"} <= set(defs.resources)


def test_mes_database_query(lab_env):
    from fablab.defs.resources import MesDatabase

    mes = MesDatabase(host=os.environ["MES_HOST"], port=int(os.environ["MES_PORT"]), dbname=os.environ["MES_DB"],
                      user=os.environ["MES_USER"], password=os.environ["MES_PASSWORD"])
    df = mes.query("SELECT count(*) AS n FROM lots")
    assert int(df["n"].iloc[0]) == 9


def test_drop_zone_lists_files_by_kind_and_day(lab_env):
    from datetime import date

    from datagen import generate_files
    from fablab.defs.resources import DropZone

    generate_files(lab_env["drop"], date(2026, 12, 1), days=2)
    zone = DropZone(root=str(lab_env["drop"]))
    assert len(zone.files("cdsem", "2026-12-02")) == 15
    assert len(zone.all_files()) == 60
