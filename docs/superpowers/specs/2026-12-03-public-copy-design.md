# Copy of the last six months into eurocontrol-public — design

**Status:** approved in chat 2026-12-03 (with: skip missing files gently).

## Intent

OpenSky exposes OPDI files in a file browser over the MinIO bucket
`eurocontrol-public` (created by Marc). Only the last six months are exposed,
to limit bulk scraping. A daily job keeps that bucket a copy of the recent part
of prod's published folder: it adds the days that are missing, replaces a day
that prod published again, and removes days older than six months — in the
public bucket only.

## Goals

* `s3://eurocontrol-public/opdi/v2.0.0/` has prod's published layout:
  `flight_list/year=YYYY/dof=YYYY-MM-DD/…`, `flight_events/…` (same file names),
  `index/flight_index_YYYYMM.parquet`, `catalogue.parquet`.
* It holds exactly the days of prod's catalogue whose `dof` is within six
  months of the run's day and whose two files exist in prod.
* Its catalogue and indexes list only those days, so nothing in them points at
  a missing file.
* Each run checks the whole window, so a missed or failed run is repaired by
  the next one. Runs after a successful `opdi-daily` run, and also on its own
  daily schedule.

## Non-goals / anti-goals

* **Never write to, move or delete anything in prod's bucket.** The job reads
  `eurocontrol/opdi/…` and writes only under `eurocontrol-public/opdi/…`. A
  failure must not touch prod.
* No change to prod's files or layout; no Spark.
* Not run in dev (dev publishes elsewhere and is not exposed).

## Constraints

* One S3 key must read `eurocontrol` and write `eurocontrol-public` (a copy
  between buckets is server-side and needs both rights on one key). Which key
  has that is Marc's to say; the DAG takes it from a Kubernetes secret.
* Endpoint: the OPDI configuration's S3 endpoint (`https://s3.opensky-network.org`).

## Approaches

* **A (chosen):** a Python command in the OPDI image using pyarrow's S3 file
  system, run in a small pod. Testable; can cut the catalogue and indexes.
* B: rclone script — cannot cut catalogue and indexes, untested date logic.
* C: Spark task — needless driver and executors for file copies.

## Design

`opdi.output.public` (no Spark import), and
`python -m opdi.orchestration publish-public [--day YYYY-MM-DD] [--months 6] [--dry-run]`:

1. **Window:** days `dof` with `day − 6 calendar months ≤ dof ≤ day`
   (`day` defaults to today, UTC; the DAG passes its run's day).
2. **Wanted days:** prod catalogue days in the window whose two files exist.
3. **Copy:** for each wanted day and table, copy prod's file to the same path
   under the public root when it is missing there or its size differs (prod
   published the day again). Server-side copy; prod is only read.
4. **Remove:** in the public bucket only, delete `dof=` folders outside the
   window or no longer wanted (both tables).
5. **Catalogue and indexes:** write the public `catalogue.parquet` = prod's
   catalogue rows of the days present; for each month with a day present,
   `index/flight_index_YYYYMM.parquet` = prod's index rows of those days; delete
   public index files of months with no day left. Written after the copies, so
   they never list a file that is not there yet.
6. **Report:** copied, already there, replaced, removed, skipped, days present.

**Missing things are skipped, never a failure.** A catalogue day whose file is
missing in prod is skipped for that table (and left out of the public catalogue
and index until both files are there); no prod catalogue means nothing to copy
and nothing removed; a missing prod index month means no public index for that
month; a public folder or file that does not exist yet is simply created, and
one already gone is not an error when removing. Each skip is printed with its
path. Only an unexpected error (for example access denied) fails the run, and
only after the other days were handled; the exit code is then 1 and the next
run repairs.

**DAG** (`opensky-airflow-dags`, prod only):

* New `opensky/opdi_public.py`: DAG `opdi-public-copy`, daily, `catchup=False`,
  `max_active_runs=1`, one pod task with the OPDI image running
  `publish-public --day {{ ds }}`, small resources, `depends_on_past=False`.
* `opdi-daily`: a `TriggerDagRunOperator` after `publish`
  (`depends_on_past=False`, does not wait), so a successful publish is
  exposed at once; skipped in dev.

## Left to the builder

Pod resources, schedule time, test structure, readme wording, the secret name
(placeholder until Marc names the key).
