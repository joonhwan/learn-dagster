# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this repo is

A Korean-language Dagster study course (chapters 00–11) for C#/JS/TS developers on Windows 11. A semiconductor fab scenario runs through every chapter: measurement files and an MES database flow into an Iceberg lakehouse, organized as a medallion architecture. Each chapter has three deliverables that must stay consistent:

- `book/NN-*.md`: the book chapter (MkDocs site, Mermaid diagrams)
- `slides/NN-*.html`: a reveal.js deck. It uses vendored libs in `slides/vendor/` and a shared theme in `slides/theme/`.
- `lab/exercises/chNN/README.md`: the hands-on lab guide

The design spec and plan are in `docs/superpowers/`. Spec §10 lists every deliberate deviation from the original design. Read it before "fixing" something that looks off-plan.

## Commands

Everything Dagster-related runs **inside the container**. Run these from `lab/` in PowerShell. From Git Bash, prefix them with `MSYS_NO_PATHCONV=1`, or `/lab/...` paths get rewritten to Windows paths.

```powershell
docker compose up -d                                              # Postgres, RustFS (S3), Lakekeeper (Iceberg REST), Dagster UI :3000
docker compose exec dagster bash /lab/scripts/start.sh            # create lab/workspace from starter, seed data, init lake + pools (idempotent)
docker compose exec dagster bash /lab/scripts/test_all.sh         # dg check defs + grading tests on every solution snapshot (main regression check)
docker compose exec dagster bash /lab/scripts/test.sh ch07 --solution            # one chapter's suite against its snapshot
docker compose exec dagster bash /lab/scripts/test.sh ch07 --solution -k idempotent   # a single test (extra args go to pytest)
docker compose exec dagster bash /lab/scripts/test.sh ch07                       # same suite against the student workspace
docker compose exec dagster bash -c "cd /lab/datagen && pytest -q"              # data generator tests
docker compose exec dagster bash /lab/scripts/catchup.sh ch08     # copy a snapshot into lab/workspace (old src moved to lab/.backup/)
docker compose exec dagster bash /lab/scripts/fresh_lake.sh       # empty lake + clean drop data + reload MES (needed when crossing ch06→ch07)
docker compose exec dagster python /lab/scripts/lake_sql.py "SELECT ..."   # DuckDB over the Iceberg catalog
docker compose --profile prod up -d                               # ch11 production-style deployment (UI :3001, separate dagster_prod DB)
```

Content checks run on the host, from the repo root:

```powershell
python tools/check_content.py              # book code blocks match real files, slides have notes, no unescaped < in <pre>, relative links resolve
python tools/check_content.py --external   # also checks external URLs return 200 (slow)
uvx --with-requirements requirements-docs.txt mkdocs build --strict
```

## Architecture

### Lab code: cumulative snapshots

- **The student's work.** `lab/starter/` is copied to `lab/workspace/` by `start.sh`. `lab/workspace/` is gitignored and holds the student's working copy.
- **Snapshots.** `lab/solutions/chNN/` is a **full, cumulative snapshot** of the project at the end of chapter NN: `src/fablab/`, `pyproject.toml`, and from ch09 on a `tests/` folder. Snapshots are copies, not diffs. If you change code that exists in chapter N, also change every later snapshot that contains it.
- **ch00** is pure-Python exercises. The templates are in `lab/starter/py101/` and the answers in `lab/solutions/ch00/py101/`.
- **ch11** has only a README. Its deployment files are in `lab/docker/prod/` and in the `prod` profile in `compose.yaml`.

### The Dagster project

- **Definitions.** The project is `fablab`, with definitions in `src/fablab/defs/` loaded by `load_from_defs_folder`.
- **Final shape (ch10).**
  - Bronze ingests drop-folder files (CD-SEM CSV, KLARF-like defect files) and the MES tables. In ch10 Bronze is a custom Component (`components/measurement_ingest.py` plus `defs.yaml`).
  - Silver cleans the data and computes `in_spec`. Gold builds `wafer_quality`, `lot_yield` and `cd_spc`.
- **Partitions.** From ch07 on, assets have daily partitions (`partitions.py`, starting 2026-12-01).
- **Iceberg IO manager.** The project uses dagster-iceberg's `PandasIcebergIOManager` with **no namespace set**: the asset key prefix (`bronze/...`) becomes the Iceberg namespace. Setting a namespace overrides the prefix and breaks this.
  - Partition overwrite is done with `partition_expr` metadata, so reruns are idempotent.
- **Concurrency.** Each table has its own pool (`lake__<ns>__<table>`, limit 1) to avoid Iceberg 409 commit conflicts. The pool names are hardcoded in `lab/scripts/init_pools.sh`, so update that file when you add a table.
- **MES assets.** `bronze/mes_*` is a single `multi_asset` without partitions. It can't be subset, so select it as `key:"bronze/mes_*"`. The partitioned `daily_measurement_job` does not include it.
- **Blocking checks.** Only missing CD values block Silver. Out-of-spec values pass through on purpose (see spec §10).

### Grading tests (`lab/tests/`)

- **Suites.** Concept suites live in `suites/sNN_*.py`. Each `chNN/test_chNN.py` star-imports every suite up to chapter NN, so a fix to a suite applies to all later chapters.
- **Isolation.** `conftest.py` isolates the tests with a temporary SQLite Iceberg catalog, a temporary drop folder and a separate `mes_test` Postgres DB. Tests never touch the student's lakehouse.
- **Invariant.** Each chapter's tests pass on its own snapshot and fail on the previous one.
- **How the code under test is chosen.** `test.sh --solution` sets `PYTHONPATH` to the snapshot's `src`. Without `--solution` the tests use the workspace, which is editable-installed into the container venv `/opt/venv`.

### Environment

- **Containers.** `lab/compose.yaml` runs these services:
  - `postgres`: holds the MES data, the Dagster storage and the Lakekeeper catalog.
  - `rustfs`: S3-compatible object storage. It replaced MinIO.
  - `iceberg-rest`: the Lakekeeper catalog.
  - `dagster`: runs `dg dev`. It also exposes debugpy on 5678, which `scripts/debug_asset.sh` uses.
- **Versions.** Images and Python packages are pinned on purpose (Dagster 1.13.33, dagster-iceberg 0.3.14, pyiceberg 0.11.1, DuckDB 2.0.1). Ports bind to 127.0.0.1 only.
- **Two virtual environments.** The container uses `/opt/venv`. The host `lab/workspace/.venv` exists only for VS Code IntelliSense.
- **Synthetic data.** `lab/datagen/` (`python -m datagen generate|reset|drip`, plus `--anomalies`) generates the fab data into `lab/drop/` and the `mes` DB.

## Writing course content

- **`check_content.py` code blocks.** Every `python`/`yaml`/`toml` block in the book must appear (whitespace-insensitive) in a snapshot or infra file. Put `<!-- illustrative -->` on the line above a block that is intentionally not real code.
- **Slides.** Every slide except the title needs `<aside class="notes">`. Escape `<` as `&lt;` inside `<pre>`. Slides must fit 1280×720: keep code blocks to about 15 lines and lists to about 6 items. Mermaid is rendered by `theme/course.js` before Reveal initializes.
- **Korean prose.** Write natural technical Korean, not translationese. Keep Dagster terms in English (asset, materialize, partition, resource).
- **Commands for students.** Host commands go in `powershell` blocks and must work in Windows PowerShell 5.1, the Windows 11 default. Avoid nested `\"` quoting; wrap long commands in a script under `lab/scripts/`, as `debug_asset.sh` does.
- **Verify before writing.** Run CLI commands and UI names against the real environment before putting them in the course. Facts that tripped earlier drafts:
  - The 1.13 UI has Catalog and Lineage, not an "Assets" menu.
  - `+key:"x"` means all upstream, while `1+key:"x"` means one level up.
  - `dg launch --partition-range` requires `BackfillPolicy.single_run()`.
- **Licenses.** Code is MIT (`LICENSE`); prose and figures are CC BY 4.0. Dagster University material is credited in `NOTICE.md` (Apache 2.0). dagster-open-platform is linked only, never copied.
