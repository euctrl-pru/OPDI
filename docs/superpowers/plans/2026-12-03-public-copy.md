# Public copy of the last six months Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A daily, self-repairing copy of the last six months of prod's published OPDI files into `s3://eurocontrol-public/opdi/v2.0.0/`, same layout, with catalogue and indexes cut to the days present, never touching prod.

**Architecture:** `opdi.output.public` works on any pyarrow `FileSystem` (S3 in production, local folders in tests): plan the window, copy missing or changed day files (server-side `copy_file`), remove expired day folders in the target only, then write the cut catalogue and indexes. `opdi.orchestration publish-public` builds the S3 file system from the OPDI configuration and environment keys. A new prod-only DAG runs it daily and `opdi-daily` triggers it after `publish`.

**Tech Stack:** pyarrow (`pyarrow.fs`, `pyarrow.parquet`), python-dateutil, Airflow KubernetesPodOperator / TriggerDagRunOperator.

**Spec:** `docs/superpowers/specs/2026-12-03-public-copy-design.md`

## Global Constraints

- The source (prod published folder) is only read: no write, move or delete call ever takes a source path.
- Target root: `eurocontrol-public/opdi/v2.0.0` (pyarrow paths, no scheme); source root: `<release_root>/published` with `s3a://` stripped.
- Window: `day - relativedelta(months=6) <= dof <= day`.
- Same file names and folders as prod (`flight_list/year=YYYY/dof=YYYY-MM-DD/flight_list_YYYYMMDD.parquet`, …, `index/flight_index_YYYYMM.parquet`, `catalogue.parquet`).
- Missing things are skipped and reported, never a failure; only unexpected errors fail, after the rest is done.
- No Spark session is started. Tests: `env -u SPARK_HOME uv run python -m pytest`.

## Review Focus

- A day in prod's catalogue with one of its two files missing: neither file is in the public catalogue/index, the present file may be copied but the day is not listed. Pinned in Task 1.
- Prod published a day again (size differs): the public file is replaced. Pinned in Task 1.
- No prod catalogue / no prod index for a month: nothing copied / no public index for that month, run succeeds. Pinned in Task 1.
- A copy that raises (e.g. permission): other days still handled, error reported, exit 1. Pinned in Task 1.
- The source is never written: a test wraps the file system and fails on any write/delete under the source root. Pinned in Task 1.

---

### Task 1: `opdi.output.public`

**Files:**
- Create: `src/opdi/output/public.py`
- Test: `tests/test_public_copy.py`

**Interfaces:**
- Produces: `window(day: date, months: int = 6) -> tuple[date, date]`; `copy_to_public(filesystem, source: str, target: str, day: date, months: int = 6, dry_run: bool = False, log=print) -> dict` with keys `days` (sorted list of dates listed publicly), `copied`, `replaced`, `present`, `removed` (ints, files), `skipped` (list of str paths), `errors` (list of str).
- Consumes: `PUBLISHED_TABLES`, `partition_folder`, `file_name` from `opdi.output.published`.

- [ ] **Step 1: Failing tests** (fixture: a local prod folder built with pyarrow: catalogue with days 2026-05-01, 2026-06-15, 2026-11-20; both files per day; index files 202605, 202606, 202611 with a row per flight `{flight_id, dof, file}`; run day 2026-12-03)
  - `test_window_is_six_calendar_months`: `window(date(2026,12,3)) == (date(2026,6,3), date(2026,12,3))`; `window(date(2026,8,31))[0] == date(2026,2,28)`.
  - `test_copies_the_days_of_the_window_in_the_same_layout`: target files == source files of 06-15 and 11-20; 05-01 absent; `days == [06-15, 11-20]`, `copied == 4`.
  - `test_catalogue_and_indexes_list_only_the_days_present`: public catalogue days == days; index files 202606, 202611 only, each with rows of present days only.
  - `test_a_second_run_copies_nothing`: `copied == 0`, `present == 4`.
  - `test_a_day_published_again_is_replaced`: change a source file's bytes → `replaced == 1`, bytes equal.
  - `test_days_that_left_the_window_are_removed_from_the_target_only`: run on 2026-12-03, then on 2027-01-01 (06-15 leaves) → target has no 06-15 folder, source still has it, 202606 index removed from target.
  - `test_a_missing_source_file_is_skipped_and_the_day_not_listed`: delete source flight_events of 11-20 → no error, its path in `skipped`, 11-20 not in `days`/catalogue/index.
  - `test_no_source_catalogue_is_a_quiet_no_op`: empty source → all counts 0, no errors, target untouched.
  - `test_a_failing_copy_is_reported_and_the_rest_done`: file system wrapper raising `PermissionError` on copy of one file → that day not listed, others copied, `errors` has one entry.
  - `test_the_source_is_never_written`: wrapper records every `copy_file` dst / `delete_*` / `open_output_stream` / `create_dir` path; none starts with the source root.
  - `test_dry_run_changes_nothing`: target stays empty, counts reported.
- [ ] **Step 2: Run** `env -u SPARK_HOME uv run python -m pytest -q tests/test_public_copy.py` → ImportError.
- [ ] **Step 3: Implement.** Plan wanted days from the source catalogue (missing → no-op) filtered to the window; per day and table: source missing → skip; target missing → copy; size differs → copy (replaced); else present. A day is listed when both target files exist after this step. Remove target `dof=` folders not listed and outside the window (and stale empty `year=` folders). Write catalogue (`pq.write_table`, zstd) of listed days, and per month of listed days the source index rows of listed days (source index month missing → skip); delete target index files of other months. Wrap each day and each write in try/except collecting `errors`.
- [ ] **Step 4: Run tests** → PASS.
- [ ] **Step 5: Commit** `public: copy of the last six months of published files`.

### Task 2: Command `publish-public`

**Files:** Modify `src/opdi/orchestration.py` (function `publish_public(warehouse=None, worldwide=True, day=None, months=6, dry_run=False, target=PUBLIC_TARGET) -> dict`, parser, `main`, docstring usage line); Test: `tests/test_public_copy.py`.

**Interfaces:** `PUBLIC_TARGET = "eurocontrol-public/opdi"` (release appended: `f"{PUBLIC_TARGET}/{RELEASE}"`); S3 file system `pyarrow.fs.S3FileSystem(access_key, secret_key, endpoint_override=config.spark.s3_endpoint)` from `AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY`; exit 1 when `errors`.

- [ ] Tests: `test_publish_public_command_is_wired` (parse `["publish-public", "--day", "2026-12-03", "--months", "6", "--dry-run"]`), `test_publish_public_runs_on_local_folders` (monkeypatch the file-system factory to `LocalFileSystem` and warehouse to a tmp folder; exit code 0; files appear). Run → FAIL; implement; run → PASS; commit `orchestration publish-public`.

### Task 3: Readme

Section "The public copy" under "Where the output goes": what is copied, window, never touches prod, the command, missing files skipped. Commit.

### Task 4: DAG (repo `opensky-airflow-dags`, branch from `origin/main` after MR 58)

- `opensky/opdi_public.py`: DAG `opdi-public-copy`, created only when `OSKY_ENVIRONMENT != "dev"`; `schedule=timedelta(days=1)`, `start_date` = deploy day, `catchup=False`, `max_active_runs=1`, `default_args depends_on_past False, retries 2`; one `KubernetesPodOperator` with `OPDI_IMAGE`, args `publish-public --warehouse OPDI_WAREHOUSE --day {{ ds }}`, keys from secret `OPDI_PUBLIC_SECRET` (placeholder `eurocontrol-public-copy-secret`, keys `AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY`), small resources.
- `opdi_spark.create_opdi_day_tasks` gets `trigger_public: bool = False`; `opdi_daily` passes `True` outside dev: `TriggerDagRunOperator(task_id="trigger_public_copy", trigger_dag_id="opdi-public-copy", depends_on_past=False, wait_for_completion=False)` downstream of `publish`.
- Verify: `python3 -c ast.parse` on the three files; commit.

### Task 5: Release

PR on GitHub; after merge image `v4.1.1-13` (checked to contain `publish-public`); DAG MRs to `dev` and `main`; with the user: secret from Marc, a `--dry-run` from the laptop against `eurocontrol-public`, then a real run and a listing check.
