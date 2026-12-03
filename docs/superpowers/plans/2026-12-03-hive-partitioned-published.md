# Hive-partitioned published files Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Publish `flight_list` and `flight_events` under `<table>/year=YYYY/dof=YYYY-MM-DD/<table>_YYYYMMDD.parquet`, move the days already published on dev into that layout without recomputing, and make every reader (pandas, DuckDB, Trino) and the DAG follow.

**Architecture:** Only the paths change: `PublishedLayout` builds the partition folders, the single-file writer and safe replace stay. A `migrate_to_hive` function moves legacy files with Hadoop FS renames under the publish lock and rebuilds the monthly indexes. DuckDB views read with `hive_partitioning = true`; Trino tables become `partitioned_by = ARRAY['year','dof']` and the DAG syncs partitions after `publish`.

**Tech Stack:** PySpark (Hadoop FS API), pyarrow, DuckDB 2.0, Trino Hive connector, Airflow KubernetesPodOperator.

**Spec:** `docs/superpowers/specs/2026-12-03-hive-partitioned-published-design.md`

## Global Constraints

- Partition folders: `year=YYYY` then `dof=YYYY-MM-DD`; file name unchanged (`flight_list_YYYYMMDD.parquet`, `flight_events_YYYYMMDD.parquet`).
- `dof` stays a column inside each file; `year` exists only in the path.
- Index and catalogue locations unchanged; index `file` column = path relative to the published folder, e.g. `flight_list/year=2026/dof=2026-06-14/flight_list_20260614.parquet`.
- File contents unchanged (columns, sort, row groups, Bloom filters, zstd 9).
- Trino partition columns last, in order `year integer`, `dof date`.
- Run tests with `uv run pytest`.

## Review Focus

- A migration that stops half way and is run again finishes without loss (target exists, source gone → skip; both exist with equal size → delete source; sizes differ → raise naming both paths). Pinned in Task 2.
- A day published on 31 December or 1 January lands in the right `year=` folder and the month index of that month only. Pinned in Task 1.
- `published_days` (orchestration) still sees migrated days, so `publish` is not redone. Pinned in Task 2.
- DuckDB views over a whole folder (no dates) find the nested files and expose `year`, `dof` without duplicating `dof`. Pinned in Task 3.
- Migration with nothing to move (already migrated or empty) reports zero and exits 0. Pinned in Task 2.

---

### Task 1: Writer paths and monthly index

**Files:**
- Modify: `src/opdi/output/published.py` (`PublishedLayout`, `_month_files`, `update_index`, module docstring)
- Modify: `src/opdi/output/schema.py` (index `file` description example)
- Test: `tests/test_published_build.py`

**Interfaces:**
- Produces: `PublishedLayout.day_folder(table: str, day: date) -> str` (`<root>/<table>/year=YYYY/dof=YYYY-MM-DD`); `flight_list(day)` / `flight_events(day)` return files inside it; `legacy_flight_list(day)` / `legacy_flight_events(day)` return the old flat paths; module constant `PUBLISHED_TABLES = ("flight_list", "flight_events")`.

- [ ] **Step 1: Update tests to the new layout**

`test_layout_paths`: `flight_list(DAY)` ends with `/flight_list/year=2026/dof=2026-06-14/flight_list_20260614.parquet`; same for events; `legacy_flight_list(DAY)` ends with `/flight_list/flight_list_20260614.parquet`.
`test_publish_day_writes_one_file_per_table_and_no_temporary_files`: expected file list uses the new paths.
`test_republishing_replaces_the_day_exactly_once`: `files["trk_3"] == "flight_list/year=2026/dof=2026-06-15/flight_list_20260615.parquet"`.
New `test_a_new_year_day_goes_to_its_own_year_and_month`: `layout.flight_list(date(2025,12,31))` contains `year=2025/dof=2025-12-31`; with `layout.flight_list(date(2026,1,1))` in place as a file, `_month_files(spark, layout, date(2025,12,1))` returns only the 2025-12-31 file.

- [ ] **Step 2: Run, expect failures on paths**

Run: `uv run pytest tests/test_published_build.py -q`

- [ ] **Step 3: Implement**

`_month_files` lists `flight_list/year=YYYY/` folders whose name starts with `dof=YYYY-MM-` and returns the `.parquet` files inside. `update_index` builds `file` with `regexp_extract(_metadata.file_path, '(flight_list/year=[0-9]{4}/dof=[0-9-]{10}/[^/]+)$', 1)`. Spark must not infer partitions from these paths: read the explicit file list (if Spark adds `year`/`dof` partition columns, pass `basePath` per file is not possible, so drop inferred `year` and rely on the file's `dof`). Update the docstrings that show paths.

- [ ] **Step 4: Run tests**

Run: `uv run pytest tests/test_published_build.py tests/test_published_schema.py -q` → PASS

- [ ] **Step 5: Commit** `step 09: publish into year=/dof= partition folders`

### Task 2: Migration of the flat layout

**Files:**
- Modify: `src/opdi/output/published.py` (new section "--- moving to the partitioned layout ---")
- Modify: `src/opdi/orchestration.py` (`migrate_hive`, parser `migrate-hive`, `main`, module docstring usage line)
- Test: `tests/test_published_migrate.py` (new)

**Interfaces:**
- Consumes: `PublishedLayout.day_folder`, `legacy_*`, `PUBLISHED_TABLES`, `PublishLock`, `update_index`, `_Files`.
- Produces: `migrate_to_hive(spark, layout, dry_run: bool = False) -> dict` with keys `moved: int`, `skipped: int`, `months: list[str]` (`YYYY-MM`), `left: list[str]` (flat files still there); `orchestration.migrate_hive(warehouse=None, worldwide=True, dry_run=False) -> dict`.

- [ ] **Step 1: Write failing tests** (publish two days with the existing fixtures, then move their files back to the legacy paths to simulate the old layout)

- `test_migration_moves_flat_files_and_rebuilds_the_index`: after `migrate_to_hive`, `_parquet_files(root)` equals the new-layout list; index `file` values use new paths; `result["moved"] == 4`, `result["left"] == []`.
- `test_migration_is_a_move_not_a_rewrite`: file bytes before == after (`Path.read_bytes`).
- `test_migration_dry_run_changes_nothing`: file list unchanged, `result["moved"] == 4`.
- `test_migration_again_is_a_no_op`: second run → `moved == 0`, `skipped == 0`, `left == []`.
- `test_migration_finishes_a_half_done_move`: copy one file to its new path without deleting the source → run → source gone, `skipped == 1`.
- `test_migration_stops_when_both_copies_differ`: target with different bytes → `RuntimeError` naming both paths, source kept.
- `test_published_days_sees_migrated_days`: `orchestration.published_days` on a stub storage (`spark`, `base_path`) returns both days.
- `test_migrate_hive_command_is_wired`: `orchestration._parser().parse_args(["migrate-hive", "--dry-run"]).dry_run is True`.

- [ ] **Step 2: Run, expect ImportError** `uv run pytest tests/test_published_migrate.py -q`

- [ ] **Step 3: Implement `migrate_to_hive`**

Under `PublishLock`: for each table, list flat files matching `^<table>_(\d{8})\.parquet$` in `<root>/<table>/`; parse the day; apply the skip/delete/raise rule from Review Focus, else `files.rename(src, target)` (rename creates the parent). Collect months; after moves (not in dry run) call `update_index` per month. Print one line per table with counts. `migrate_hive` in orchestration mirrors `clear_publish_lock` (non-distributed session, prints the summary).

- [ ] **Step 4: Run tests** → PASS

- [ ] **Step 5: Commit** `orchestration migrate-hive: move the published files into the partition folders`

### Task 3: pandas reader and DuckDB views

**Files:**
- Modify: `src/opdi/published.py` (`file_url`, `_duckdb_files`, docstrings)
- Modify: `src/opdi/sql/render.py` (`duckdb_views_template`: `hive_partitioning = true` on `flight_list` and `flight_events`); regenerate `src/opdi/sql/views.sql`
- Test: `tests/test_published_reader.py`

**Interfaces:**
- Consumes: the layout of Task 1 (paths only; this module must not import Spark).

- [ ] **Step 1: Update/add tests**

`test_file_url` expects `https://x.org/v2.0.0/flight_events/year=2026/dof=2026-06-14/flight_events_20260614.parquet`.
`test_duckdb_views_over_a_folder_use_a_wildcard`: SQL contains `flight_list/*/*/*.parquet`; counts unchanged.
New `test_duckdb_views_expose_year_and_dof_once`: columns of `select * from flight_list` contain `year` and `dof` exactly once each; `select count(*) from flight_events where dof = DATE '2026-06-14'` equals the pandas count for DAY; `select distinct year` == `[2026]`.

- [ ] **Step 2: Run, expect failures**
- [ ] **Step 3: Implement; run `uv run python -m opdi.sql.render`**
- [ ] **Step 4: `uv run pytest tests/test_published_reader.py -q`** → PASS
- [ ] **Step 5: Commit** `reader: read the partition folders; DuckDB views with hive_partitioning`

### Task 4: Trino partitioned tables

**Files:**
- Modify: `src/opdi/output/schema.py` (`YEAR_PARTITION = Column("year", "int", "", "Year of dof, from the folder year=YYYY of the file.", "folder name", "identity")`; use an existing group value)
- Modify: `src/opdi/sql/render.py` (`_TRINO_TYPES["int"] = "integer"`; `trino_tables` for `flight_list`/`flight_events`: columns without `dof`, then `year`, then `dof`, and `partitioned_by = ARRAY['year', 'dof']`; docstring says partitions are added with `CALL system.sync_partition_metadata`); regenerate `src/opdi/sql/trino/*.sql`
- Test: the existing render/SQL test file (find with `grep -l trino_tables tests`)

- [ ] **Step 1: Failing test** `test_daily_tables_are_partitioned_by_year_and_dof`: for each of the two tables the statement contains `partitioned_by = ARRAY['year', 'dof']` and its last two column lines start with `year integer` and `dof date`; `flight_index` has no `partitioned_by`.
- [ ] **Step 2: Run, expect FAIL**
- [ ] **Step 3: Implement; regenerate SQL**
- [ ] **Step 4: Full suite `uv run pytest -q`** → PASS (apart from tests already failing on the branch before this work; note them)
- [ ] **Step 5: Commit** `Trino: flight list and events partitioned by year and dof`

### Task 5: Readme

**Files:** Modify `readme.md` ("Reading the published files" layout block, DuckDB example with `hive_partitioning`, a "Moving to the partitioned layout" paragraph with the `migrate-hive` command and the one-off Trino drop/create + `sync_partition_metadata`).

- [ ] Edit, then commit `readme: partitioned published layout and its migration`

### Task 6: DAG partition sync (repo `opensky-airflow-dags`)

**Files:**
- Modify: `opensky/opensky_trino.py` (`create_partition_sync_task(task_id, tables, schema="osky", **kwargs)`; `SCHEMA` env var replaces the hard-coded `osky` in the script)
- Modify: `opensky/opdi_spark.py` (`OPDI_TRINO_SCHEMA = "opdi"`; in `create_opdi_day_tasks`, a `sync_published_partitions` task for `["flight_list", "flight_events"]` downstream of `publish` only, so a sync failure never blocks `prune`)

- [ ] **Step 1:** `python -c "import ast,sys; [ast.parse(open(f).read()) for f in sys.argv[1:]]" opensky/opensky_trino.py opensky/opdi_spark.py` → no error
- [ ] **Step 2: Commit** `OPDI: sync the published partitions in Trino after publish`

### Task 7: Dev rollout (with the user, each outward step confirmed)

1. Push the opdi branch, merge to `main` on GitHub (the image installs from it).
2. Build and push `quintengs/opdi-spark:v4.1.1-12`; bump `OPDI_IMAGE`; push the DAG repo.
3. Pause `opdi-daily`/`opdi-backfill`; run `migrate-hive --dry-run`, then for real.
4. In Trino: drop `flight_list`, `flight_events`; run `tables.sql` (with the dev catalog/schema) and `views.sql`; `CALL system.sync_partition_metadata('<schema>','flight_list','ADD')` and for `flight_events`.
5. Unpause; after one day publishes, check: new folder exists, DuckDB `where dof = …` count equals the catalogue row, Trino `select count(*) … where dof = …` same.
