# Hive-partitioned published files — design

**Status:** approved in chat 2026-12-03. Implementation plan to follow.

## Intent

The working tables (steps 01–04b) are already Hive-partitioned (`dof=YYYY-MM-DD/`).
The published files of step 09 are not: each table is one flat folder of
`<table>_YYYYMMDD.parquet` files, so DuckDB, pyarrow and Trino cannot skip
files by date. The team wants the published flight list and flight events in
a Hive layout partitioned by **year and date of flight**, and a one-off script
that moves the days already published on dev into it, so nothing has to be
recomputed (the working events of published days are pruned, so republishing
them is impossible anyway).

## Goals

* New days publish to
  `published/<table>/year=YYYY/dof=YYYY-MM-DD/<table>_YYYYMMDD.parquet`
  for `flight_list` and `flight_events`.
* A migration command moves existing flat files into that layout and rebuilds
  the monthly index, without re-reading the data. Safe to re-run.
* Readers (`opdi.published`, `duckdb_views`, Trino DDL) use the new layout,
  with partition pruning on `year` and `dof`.
* The DAG registers new partitions in Trino after each publish.

## Non-goals

* No change to the working tables, the index or catalogue file locations, the
  file contents (columns, sort order, row groups, Bloom filters, zstd level),
  or the safe replace of `replace_file`.
* No published tracks.
* No reading of the old flat layout after migration (readers move to the new
  layout only).

## Constraints

* `dof` stays a column inside each file. Verified on DuckDB 2.0.1: the folder
  value and the file column merge into one `DATE` column and a `dof` filter
  opens only that day's file. pyarrow needs the partition types given
  (`year` int32, `dof` date32). Trino's Hive connector takes partition values
  from the path.
* S3 has no rename: a move is copy + delete (Hadoop FS `rename`). Fine for
  ~270 days × 2 files.
* Migration must not run beside a publish: it takes the publish lock.

## Approaches

* **A (chosen): keep the single-file writer, change the paths.** Keeps every
  file-level optimisation and the safe replace.
* B: Spark `partitionBy('year','dof')`. Rejected: several `part-` files with
  random names per day, loses Bloom sizing per file and the safe replace.
* C: leave Trino unpartitioned with recursive directories. Rejected: needs a
  catalog setting on OpenSky's side and gives no pruning.

## Design

* `PublishedLayout.flight_list(day)` / `flight_events(day)` return the new
  paths; a helper `day_folder(table, day)` builds `year=…/dof=…`. Flat
  (legacy) paths stay available as `legacy_flight_list` / `legacy_flight_events`
  for the migration.
* `_month_files` (index build) lists `flight_list/year=YYYY/dof=YYYY-MM-*/`.
  The index `file` column becomes `flight_list/year=YYYY/dof=YYYY-MM-DD/<name>`.
  `_aside` keeps the file name, which stays unique per day.
* `opdi.published.file_url` returns the new path; `duckdb_views` globs
  `<table>/*/*/*.parquet` with `hive_partitioning = true` (or the explicit
  list of day files when a range is given; DuckDB then derives the partition
  columns from those paths too).
* `opdi.sql.render`: `flight_list` and `flight_events` get
  `partitioned_by = ARRAY['year','dof']`, with `year integer` and `dof date`
  last in the column list (Hive connector rule). The existing Trino tables
  must be dropped and recreated once (external tables: dropping keeps the
  files).
* `opdi.orchestration migrate-hive [--dry-run]`: under the publish lock,
  move each legacy file to its new path (skip when the target exists and the
  source is gone; when both exist, keep the target and remove the source only
  if sizes match, otherwise stop and report), rebuild the index of every
  month seen, and report counts and any flat files left.
* DAG: after `publish`, a Trino partition-sync task for `flight_list` and
  `flight_events`; `create_partition_sync_task` gets a `schema` argument
  (default `osky`).

## Dev rollout

Pause the DAG → deploy new image → run `migrate-hive` → recreate the Trino
tables and sync partitions → unpause and let one day publish → check with
DuckDB and Trino.

## Left to the builder

Exact CLI wiring, test structure, readme wording, the dev Trino schema name
(placeholder `opdi` in the generated SQL, as today).
