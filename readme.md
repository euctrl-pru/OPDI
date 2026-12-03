# OPDI: the Open Performance Data Initiative

OPDI is an open data set for research on air traffic performance, produced by
the Performance Review Unit of EUROCONTROL. It is built from the position
reports that aircraft broadcast (ADS-B), as collected by the
[OpenSky Network](https://opensky-network.org/), and published as two files
per day:

- **the flight list**: one row per flight (a track that lands and, after a
  stop on the ground, takes off again gives one row for each of its
  flights), with its aircraft, its departure
  and destination airports, the first and last time it was seen, and its main
  times (off-block, take-off, landing, in-block), runways, stands and the
  times it crossed distance circles around its airports;
- **the flight events**: one row per event of those flights (for example
  take-off, top of climb, the start and end of a level segment, the crossing
  of a flight level, entry onto a runway, a holding pattern), with the
  event's time, position and altitude, its measurements (distance flown and
  time passed since the flight was first seen, holding duration, and others)
  and the flight's columns.

This repository holds the pipeline that produces the files (the `opdi`
Python package, which runs on Apache Spark), a reader for the published
files, and the scripts of the studies behind each method.

The data, each column, each method and its validation are described on the
OPDI website, <https://www.opdi.aero>:

- the data: <https://www.opdi.aero/content/data/index.html> (download,
  data dictionary, releases, known limitations);
- the methods: <https://www.opdi.aero/content/methods/> (one page per method,
  for example `track-identity.html`, `airports.html`, `runway-milestones.html`).

The current release is **v2.0.0**. The previous release, v0.0.2, can still be
reproduced (see [Reproducing release v0.0.2](#reproducing-release-v002)).

## Contents

- [Reading the published files](#reading-the-published-files)
- [Installing the pipeline](#installing-the-pipeline)
- [How the pipeline works](#how-the-pipeline-works)
- [Running one day](#running-one-day)
- [Run time and resources](#run-time-and-resources)
- [Running a period](#running-a-period)
- [Where the output goes](#where-the-output-goes)
- [Coverage: worldwide or Europe](#coverage-worldwide-or-europe)
- [Configuration](#configuration)
- [Reproducing release v0.0.2](#reproducing-release-v002)
- [Studies and their variants](#studies-and-their-variants)
- [Tests](#tests)
- [Environment variables](#environment-variables)
- [Package layout](#package-layout)

## Reading the published files

The files are Parquet files, one per table and day, each in the folder of its
day, partitioned by year and date of flight (`dof`) in the Hive layout that
DuckDB, pyarrow, Spark and Trino read:

```
<release>/flight_list/year=YYYY/dof=YYYY-MM-DD/flight_list_YYYYMMDD.parquet
<release>/flight_events/year=YYYY/dof=YYYY-MM-DD/flight_events_YYYYMMDD.parquet
<release>/index/flight_index_YYYYMM.parquet   # which day holds a flight
<release>/catalogue.parquet                   # one row per published day
```

Each file keeps its `dof` column, so a file read on its own still has its
date. A reader of the folders gets `year` and `dof` from the folder names
and reads only the files of the days a filter asks for:

```sql
-- DuckDB
select dof, count(*)
from read_parquet('s3://eurocontrol/opdi/v2.0.0/published/flight_events/*/*/*.parquet',
                  hive_partitioning = true)
where dof between '2026-06-01' and '2026-06-07'   -- or: where year = 2026
group by dof;
```

With pyarrow, give the partition types:
`pyarrow.dataset.partitioning(pa.schema([("year", pa.int32()), ("dof", pa.date32())]), flavor="hive")`.

Event ids have the form `<flight_id>-E<nnnn>`, where `nnnn` counts the events
of the flight in time order (at least four digits, so ids sort in time order as
text). An id identifies an event within one release. An event whose flight is
in no flight list keeps the pipeline's own event id. Positions
have 5 decimals (about 1 m), altitudes are whole feet, columns in nautical
miles or degrees have 3 decimals, and the numbers inside `info` are cut to three decimals. The files are compressed with zstd (level 9). The settings
`published_event_id_by_flight` and `published_values_rounded` of `EventConfig`
turn the ids and the rounding off.

A day's files hold the flights whose track was first seen on that day (UTC);
the flights of a track that holds several are all in the file of the track's
day, also a flight that started after midnight. Any
Parquet reader works (pandas, R `arrow`, DuckDB, Spark). The package includes
a small reader that never starts Spark or Java:

```bash
pip install "opdi[reader]"      # adds DuckDB; PySpark, pyarrow and pandas come with the package
```

```python
from datetime import date
from opdi import published

flights = published.read_flight_list(date(2026, 6, 14))
events = published.read_flight_events(date(2026, 6, 14), types=["ATOT", "ALDT"])

# The separate flight list, events and measurements tables in the layout of
# release v0.0.2
flights_v0 = published.as_flight_list_v0(flights)
events_v0 = published.as_events(events)
measurements_v0 = published.as_measurements(events)
```

These three tables have the table and column names of release v0.0.2, in
the same order. The identifiers are text and do not match the identifiers of
release v0.0.2, which were 64-bit integers. The `version` column holds the
version of the method that produced each row (for example `events_v0.5.0`),
not the release name. As in release v0.0.2, the measurements table has a
distance flown row and a time passed row for every event, also when the
value is empty; the newer measurement types have a row only when they have a
value.

The files are read from `published.PUBLISHED_BASE_URL` by default; set the
environment variable `OPDI_PUBLISHED_URL`, or pass `base=`, to read from a
local folder (`/data/opdi/v2.0.0/`) or an S3 address (`s3://bucket/folder/`).
Over a web address each file is downloaded whole before it is read (about
400 MB for a worldwide day of flight events), also when only some columns are
asked for; from S3 or a local folder only the parts needed are read.

For SQL, `published.duckdb_views()` defines DuckDB views with the same names as
the Trino tables: `flight_list`, `flight_events`, `flight_index`, and the
separate flight list, events and measurements tables in the layout of release
v0.0.2, `flight_list_v0`, `events` and `measurements` (the same rows as the
pandas functions above):

```python
import duckdb
from opdi import published

con = duckdb.connect()
con.execute(published.duckdb_views(start=date(2026, 6, 14), end=date(2026, 6, 20)))
con.sql("select type, count(*) from events group by type").show()
```

The Trino definitions of the same tables and views are in
`src/opdi/sql/trino/` (regenerate them with `python -m opdi.sql.render`). The
tables `flight_list` and `flight_events` are partitioned by `year` and `dof`:
a newly published day is visible in Trino once its partition is added with
`CALL system.sync_partition_metadata('<schema>', '<table>', 'ADD')` (run it
after each publish; the Airflow DAG does not, as the OPDI tables are not in
Trino yet). The
catalogue (`catalogue.parquet`, one row per published day) has no Trino table:
it is a single file at the top of the published folder, and a Trino table
needs a folder of its own; read it with DuckDB or pandas. Column descriptions
longer than 256 characters are shortened in the Trino comments; the full text
is in the schema. Every
column, with its type, unit and meaning, is declared once in
`src/opdi/output/schema.py`, and the website's data dictionary is built from
it.

`CREATE TABLE IF NOT EXISTS` leaves a table that already exists unchanged,
comments included. After the descriptions in the schema change, bring the
comments on the Trino instance up to date with

```bash
pip install 'opdi[trino]'
python -m opdi.sql.apply_comments --user <name> --catalog <catalog> --schema <schema> --dry-run
python -m opdi.sql.apply_comments --user <name> --catalog <catalog> --schema <schema>
```

It reads the comments that are there and runs only the `COMMENT ON` statements
whose text differs (`--dry-run` prints them without running them). It logs in
to `trino.opensky-network.org` in the browser, like `trino
--external-authentication`. All the statements are also in
`src/opdi/sql/trino/comments.sql`.

### Moving to the partitioned layout

Releases published before the partition folders have the flat layout
`<table>/<table>_YYYYMMDD.parquet`. Move them once, without recomputing
anything, with

```bash
python -m opdi.orchestration migrate-hive --warehouse s3a://eurocontrol/opdi --dry-run
python -m opdi.orchestration migrate-hive --warehouse s3a://eurocontrol/opdi
```

It moves each file, under the same name, into its `year=YYYY/dof=YYYY-MM-DD/`
folder (on S3 a copy and a delete; the content is not read), rebuilds the
monthly indexes with the new paths, and lists any file still in the flat
layout (exit code 1 when there is one). It holds the publish lock, so run it
while no publish runs (pause the DAG). Running it again is safe. Then, once,
replace the two Trino tables, which were not partitioned (dropping an
external table keeps its files):

```sql
DROP TABLE <catalog>.<schema>.flight_list;
DROP TABLE <catalog>.<schema>.flight_events;
-- run src/opdi/sql/trino/tables.sql and views.sql (rendered for the catalog and schema), then
CALL <catalog>.system.sync_partition_metadata('<schema>', 'flight_list', 'ADD');
CALL <catalog>.system.sync_partition_metadata('<schema>', 'flight_events', 'ADD');
```

## Installing the pipeline

The pipeline needs Python 3.10 or later, Java 17 and Apache Spark 3.5 or
later (PySpark is installed with the package).

```bash
git clone https://github.com/euctrl-pru/opdi.git
cd opdi
pip install -e .              # the pipeline
pip install -e ".[reference]" # plus osmium, to build the airport layouts (step 00b)
pip install -e ".[dev]"       # plus the tools for tests and linting
pip install -e ".[airflow]"   # on the machine that runs the Airflow scheduler
```

On a Spark cluster, the executors need the same Python dependencies; the
image `docker/Dockerfile` (`quintengs/opdi-spark`) provides them. A
dependency added to the package must also be added there.

## How the pipeline works

The pipeline runs as numbered steps. Each step reads the tables of the steps
before it and writes its own:

| Step | What it does | Writes | Module |
|------|--------------|--------|--------|
| 00 | Reference tables, built once: airport detection zones (00a), airport layouts from OpenStreetMap (00b), airspaces (00c), OurAirports airports and runways (00d), the OpenSky aircraft database (00e), runway and approach grid (00f) | `h3_airport_detection_zones`, `hexaero_airport_layouts`, `opdi_h3_airspace_ref`, `oa_airports`, `oa_runways`, `osn_aircraft_db`, `h3_runway_zones` | `opdi.reference`, `opdi.ingestion` |
| 01 | Fetch the position reports (state vectors) of the day before, the day and the day after, thinned to one report per aircraft every 5 seconds | `osn_statevectors_v2` | `opdi.ingestion.osn_statevectors` |
| 02 | Split the reports into tracks (`track_id`): the reports of one aircraft under one call sign that belong together | `osn_tracks` | `opdi.pipeline.tracks` |
| 02a | Clean the tracks: set values that cannot be trusted to NULL | `osn_tracks_clean` | `opdi.cleaning` |
| 03 | Flight list: departure and destination airports, aircraft data | `opdi_flight_list` | `opdi.pipeline.flights` |
| 04 | Flight events and their measurements; events the track contradicts are removed and kept apart | `opdi_flight_events`, `opdi_measurements`, `opdi_flight_events_rejected` | `opdi.pipeline.events`, `opdi.pipeline.plausibility` |
| 04b | Copy the main milestones onto the flight list, and give each flight of a track that holds several its own row | `opdi_flight_list`, `opdi_flight_legs` | `opdi.pipeline.flight_list_step` |
| 09 | Publish the day's flight list and flight events files, the monthly index and the catalogue | `published/` | `opdi.output.published` |

Step 01b, off by default, adds ADS-C reports (satellite position reports,
mostly over oceans) to step 02; see `AdscConfig` in `src/opdi/config/adsc.py`.

Before step 04 writes the events, it checks them against the track they
come from (`opdi.pipeline.plausibility`). An event is removed only when the
facts it is checked against are all known and clearly contradict it:

| Check | Removes |
|-------|---------|
| `missing_time` | an event without a time |
| `airborne_ground_event` | an off-block or in-block time, or an entry or exit of a part of the airport layout, while the aircraft flies: more than 1,500 ft above the airport (more than 15,000 ft altitude when the airport is unknown), faster than 80 kt, and no position report within 60 s flagged on the ground |
| `runway_time_too_high` | a take-off or landing time (`ATOT`, `ALDT`) more than 1,500 ft above its airport (the event's own altitude, else the nearest position report within 60 s); a time close to the ground is kept |
| `block_after_takeoff` | an off-block time not earlier than the last take-off time of its track |
| `block_before_landing` | an in-block time not later than the first landing time of its track |

Removed events are not written to `opdi_flight_events`, have no
measurements, and do not reach the flight list or the published files. They
are kept in the working table `opdi_flight_events_rejected`, with the check
that removed them (`reject_rule`) and the facts it used (`reject_detail`,
JSON). Step 04 prints, per day, the number of events kept and removed by each
check. The settings are the `plausibility_*` fields of `EventConfig`; the
v0.0.2 settings turn the checks off.

A day's steps process the flights that started on that day, whole, even when
they end on the next day. A day can therefore be processed only once the
following day is complete.

## Running one day

On the OpenSky cluster, one command runs every step of a day, checks the free
space first and skips the steps already finished:

```bash
python -m opdi.orchestration reference                 # step 00, once
python -m opdi.orchestration day --day 2026-06-14      # steps 01 to 09
python -m opdi.orchestration day --day 2026-06-14 --adsc   # the same, with ADS-C as a second source
python -m opdi.orchestration step --step 04 --day 2026-06-14 --force   # one step again
```

Every finished step is recorded in the warehouse, so running a command again
continues where it stopped, on any machine. `python -m opdi.orchestration
--help` lists every command, including `check-space` and `prune` (removing the
working tables that are no longer needed).

A worldwide day takes about 1.7 hours on the OpenSky cluster with its 13
executors; step 02 (the tracks) and step 04 (the events) take most of it. The
reference tables of step 00 are built once per warehouse and take about 2.5
hours. See [Run time and resources](#run-time-and-resources).

Step 00b reads the airport ground layouts from an OpenStreetMap extract
that keeps only the `aeroway` objects. Without `OPDI_OSM_PBF`, it builds a
worldwide one from Geofabrik (`opdi.reference.osm_world`): it downloads the
nine regions of the world one after the other (about 90 GB), filters each
with the `osmium` command-line tool (Ubuntu package `osmium-tool`, in the
image) while the next one downloads, and merges them into one file of a
few tens of MB. The download takes most of the time. The disk holds at most
two regions at a time, about 37 GB; `OPDI_OSM_WORK_DIR` names the folder
(default `opdi-osm` in the temporary folder). The file is kept in the
warehouse at `<release root>/_state/osm/aeroway-world.osm.pbf`, and later
builds of step 00b copy it from there; delete it to build it again from
newer OpenStreetMap data. `OPDI_OSM_PBF` names a local extract to use
instead, filtered first when its name does not start with `aeroway-`.

## Run time and resources

Measured on the OpenSky cluster on 19 and 20 November 2026: one worldwide day,
14 June 2026, with ADS-C merged in (`--adsc`), from an empty warehouse to the
published files, through `python -m opdi.orchestration`. The numbers come from
the Spark event log of each step (set `OPDI_EVENTLOG_DIR` to write them).

### The cluster

| | |
|---|---|
| Executors | 13, each with 2 CPU cores: 26 tasks at a time |
| Executor memory, steps 01 to 09 | 11 GiB Java heap and 2.5 GiB outside it |
| Executor memory, step 00 | 6 GiB Java heap and 7.5 GiB outside it (the airport zones are computed in Python) |
| Executor container | 13.5 GiB in both cases (limit 13,824 MiB) |
| Driver | on the machine that starts the command, a pod of 4 CPUs and 16 GiB; Java heap 6 GiB (10 GiB is asked for and reduced to what the pod has free) |
| Shuffle partitions | 104; 416 for step 02 |
| Spark, executor image | 4.1.1, `quintengs/opdi-spark:v4.1.1-6` |

The values are in `src/opdi/config/environments.py`, each with the measurement
behind it. Every step runs in its own Spark session, which is how step 00 gets
a different executor memory.

### The day

| Step | What it does | Time | Executor time | Highest executor memory (Java + Python) | Written |
|---|---|---|---|---|---|
| 01 | fetch and thin the reports; fetch ADS-C | 1,182 s | 26,875 s | 11.7 GiB | 25.7 GB (494 million reports of three days, 75,646 ADS-C reports) |
| 02 | build the tracks, ADS-C merged in | 1,572 s | 37,771 s | 10.7 + 0.9 GiB | 9.4 GB (158 million track points) |
| 02a | clean the tracks | 789 s | 18,711 s | 11.0 GiB | 9.2 GB |
| 03 | flight list | 469 s | 9,245 s | 11.4 GiB | 0.25 GB |
| 04 | events and measurements | 1,571 s | 31,651 s | 12.0 + 0.2 GiB | 1.3 GB |
| 04b | milestones in the flight list | 122 s | 892 s | 8.4 GiB | 0.04 GB |
| 09 | published files | 256 s | 1,125 s | 11.7 + 0.9 GiB | 0.24 GB |
| **all** | | **5,961 s (1 h 39 min)** | 126,270 s | | |

"Time" is the wall time of the step, with the start of its Spark session.
"Executor time" is the time the tasks ran, added over all executors; divided
by the time of the step it says how many of the 26 task slots were busy.

- The day published 163,831 flights and 6,067,193 events: a flight list file
  of 15 MB and a flight events file of 222 MB.
- Step 01 fetched three days of reports, because the day was the first one in
  the warehouse. On a daily run it fetches one new day and takes about a
  third of this (384 s was measured for one day).
- Step 02a ran twice. Its first attempt failed after 1,138 s when the storage
  lost an upload at the end of the write ("NoSuchUpload"); the command ran the
  step again by itself and the second attempt is the one in the table. With
  that attempt and the pause before the next one, the day took 2 h 01 min
  from start to end.
- No executor was lost during the day.

### The reference tables (step 00, once per warehouse)

| Part | What it builds | Time | Where the work runs |
|---|---|---|---|
| 00d, 00e | OurAirports tables, aircraft database | about 1 min | driver |
| 00a | airport detection zones (136 million rows) | 31 min | executors: 45,452 s of executor time, at most 6.6 GiB Java and 3.9 GiB Python per executor |
| 00b | airport layouts from OpenStreetMap (15.7 million rows, 5,129 airports) | 73 min | driver, one CPU core |
| 00f | runway and approach grid (26.7 million rows, 5,277 airports) | 14 min | driver, one CPU core |
| 00c | airspace boundaries (FIR, ANSP, countries) | 31 min | driver for 6 min, then the writes (one took 23 min) |
| **all** | | **about 2 h 30 min** | |

- Parts 00b and 00f work through the airports one after the other on the
  driver; the executors wait. The driver's Python process stayed at 1.5 GiB,
  because the rows are written in batches.
- A build that stops continues where it stopped: tables already built are
  skipped, and 00b and 00f continue after the airports already written.
- The time of 00b leaves out two waits of 24 and 7 minutes in which the
  storage did not answer one small write; with them the part took 104 min.
  Such waits come and go: a request is given up after 120 s and tried again,
  up to ten times.

### Space

The day left 47 GB in the warehouse with `--keep-internal`: 25.7 GB of
reports (three days), 9.4 GB of tracks, 9.2 GB of cleaned tracks, 1.6 GB of
working events, measurements and airport candidates, 1.3 GB of reference
tables and 0.24 GB of published files. Without `--keep-internal` the tracks of the day are removed
after publishing. `airflow/README.md` explains how the free space is checked
and which tables a day needs.

## Running a period

Two ways, both day by day:

- **Airflow.** `airflow/dags/opdi_pipeline.py` defines a daily run and a
  backfill of any range of days. `airflow/README.md` explains the set-up, the
  settings, how disk space is protected and what a day costs.
- **`run_period.py`**, from a terminal on the machine that hosts the Spark
  driver:

  ```bash
  python run_period.py --start 2026-06-01 --dry-run   # show the plan
  python run_period.py --start 2026-06-01             # seven days
  python run_period.py --start 2026-06-01 --days 1 --steps 04
  ```

  Running the same command again after a failure continues where it stopped.

`opdi run` (and `python -m opdi`, with the same arguments) runs the steps over a date range in one local
Spark session, without the cluster; it is meant for small tests.

## Where the output goes

All tables are kept in one **warehouse**, a storage prefix. In the `opensky`
environment it is the `--warehouse` argument if given, else the
`OPDI_WAREHOUSE` environment variable, else `s3a://eurocontrol/opdi`. Each
release has its own folder in it, the release root, for example
`s3a://eurocontrol/opdi/v2.0.0/`:

| Folder | Holds |
|--------|-------|
| `published/` | The published files: `flight_list/` and `flight_events/` (in `year=YYYY/dof=YYYY-MM-DD/` folders), `index/`, `catalogue.parquet` |
| `_state/` | Which steps of which days are finished, and the steps' progress logs |
| other folders | The reference tables and the working tables of the steps |

Every command prints the warehouse, the release root and the coverage when it
starts. In the `local` environment the tables are Iceberg tables in a local
catalog (or plain Parquet folders when `spark.enable_iceberg` is off).

### The public copy

The last six months of the published files are also copied into the public
bucket `eurocontrol-public`, which OpenSky shows in a file browser:

```
s3://eurocontrol-public/opdi/v2.0.0/
├── flight_list/year=YYYY/dof=YYYY-MM-DD/flight_list_YYYYMMDD.parquet
├── flight_events/year=YYYY/dof=YYYY-MM-DD/flight_events_YYYYMMDD.parquet
├── index/flight_index_YYYYMM.parquet   # only the rows of the days there
└── catalogue.parquet                   # only the days there
```

```bash
python -m opdi.orchestration publish-public --warehouse s3a://eurocontrol/opdi --dry-run
python -m opdi.orchestration publish-public --warehouse s3a://eurocontrol/opdi [--day 2026-12-03] [--months 6]
```

Each run checks the whole window (six calendar months up to `--day`, today by
default): it copies the files that are missing or whose size changed (a day
published again), removes from the public copy the days that left the window,
and writes the catalogue and indexes of the days that are there. The published
folder is only read. Files that are missing are skipped and reported; a day is
listed only when both its files are there. It starts no Spark session and reads
the S3 keys from `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`. One key does
both sides (a copy between two buckets happens on the server) and needs, on
`eurocontrol`, `s3:GetObject` and `s3:ListBucket`, and on `eurocontrol-public`,
`s3:GetObject`, `s3:PutObject`, `s3:DeleteObject` and `s3:ListBucket` (without
`ListBucket`, a file that is not there yet is reported as access denied). It
refuses a target in the bucket of the published files. The Airflow DAG
`opdi-public-copy` runs it every day and after each successful publish.

## Coverage: worldwide or Europe

The pipeline processes the whole world by default. `--europe` on the command
line, or `OPDIConfig.for_environment(env, worldwide=False)` in code, keeps
only positions inside the European box (`opdi.coverage.EUROPE_BBOX`), which
is the coverage of release v0.0.2. A warehouse records the coverage that
built it, and a run with the other coverage is refused, so the two are never
mixed.

The accuracy figures on the website were measured against European reference
data. Outside Europe the results have not been validated.

## Configuration

Every setting is a field of a dataclass in the package `src/opdi/config/`
(one module per part of the pipeline, for example `events.py`), with its
meaning, unit and default described there:

```python
from opdi.config import OPDIConfig

config = OPDIConfig.for_environment("opensky")   # or "local"
config.detection.endpoint_radius_nm               # 30.0
config.events.ring_radii_nm                       # (40.0, 50.0, 60.0, 100.0, 110.0, 120.0)
config.segmentation.method                        # "standard"
```

Thresholds are in aviation units with the unit in the field name (`_ft`,
`_nm`, `_kt`, `_seconds`). The stored position reports are in SI units
(metres, metres per second), as OpenSky delivers them; where a threshold meets
such a column, the column is scaled to the threshold's unit for the
comparison only.

Each method that changed after release v0.0.2 has its own on/off field in
`EventConfig` or `DetectionConfig`, on by default and off in the v0.0.2
settings (`EventConfig.legacy()`). The four most recent, all in
`src/opdi/config/events.py` and published as `events_v0.5.0` (flight list
`v6.1.0`):

| Field | What it does |
|-------|--------------|
| `flight_list_one_row_per_flight` | A track that lands, stays at least `flight_stop_min_ground_s` (300 s) on the ground and takes off again gets one flight-list row per flight (`<track_id>-L<n>`, table `opdi_flight_legs`), and step 04 also draws the distance circles around the airports of the stops. |
| `off_block_at_start_of_push_back` | The off-block time is the start of a slow push-back (1 to 3 kt, read from the displacement of the positions) when one lies at most `push_back_max_stop_seconds` (600 s) before the first movement found by speed. On a track that holds several flights the search starts after the aircraft reached its stand, so the last metres of the taxi-in are not taken for the push-back of the next flight. |
| `off_block_names_where_first_seen` | An off-block time says in `info.first_seen_on` where the aircraft was first received on the ground: `stand`, `apron`, `taxiway` or `other`. First received on a taxiway, the off-block time is usually minutes late. The field is absent on the off-block time of a later flight of a track, which was followed from its landing. |
| `runway_window_by_median_distance` | The runway window method (`info.method = "legacy"`, used where no report on the runway was received) names the runway whose centre line the reports of the initial climb or final descent are nearest to, report by report (the smallest median distance). Of two parallel runways a few hundred metres apart, the middle position of the reports could be nearer the wrong one after a turn. |

How each was measured, and how to measure a change of your own, is in
`benchmarks/CORRECTIONS.md`.

## Reproducing release v0.0.2

Release v0.0.2 used other methods for track identity, airports and events.
They remain available as settings:

```python
from dataclasses import replace
from opdi.config import DetectionConfig, EventConfig, OPDIConfig

config = OPDIConfig.for_environment("opensky", worldwide=False)
config.segmentation.method = "legacy"          # track rule of v0.0.2
config.ingestion.decimation = "modulo"         # thinning of v0.0.2
config.detection = DetectionConfig.legacy()    # airport detection of v0.0.2
config.events = EventConfig.legacy()           # events of v0.0.2 (events_v0.0.2)
config.cleaning = replace(config.cleaning, feeds_flight_list=False)  # uncleaned tracks
```

The test `tests/test_golden_outputs.py` runs both this configuration and the
default one over a synthetic day and compares every output with reference
files, so a change that alters either is noticed.

The `track_id` values of release v0.0.2 and of release v2.0.0 differ for the
same flight, because the track rules differ, and nothing in the tables says
which rule produced an id; ids of the two releases do not join.

In the published files, `flight_id` is the `track_id` for a track that holds
one flight. A track that holds several flights (a landing, at least five
minutes on the ground and a new take-off) has the rows `<track_id>-L1`,
`<track_id>-L2`, ... and no row under the bare `track_id`: to join published
flights with tracks, remove the ending `-L<number>` from `flight_id`. Flight
lists with one row per flight have the version `v6.1.0`.

## Studies and their variants

Every method was chosen by a study that compared it with alternatives against
reference data (EUROCONTROL's airport operations data). The studies are
summarised on the website, with links to the full reports. Their scripts are
in `benchmarks/`, which is separate from the package: the package never
imports from it. The alternative methods the studies compared, which are not
part of the package, are in `benchmarks/study_variants/`; a study script
registers them before use (see `benchmarks/README.md`).

## Tests

```bash
.venv310/bin/python -m pytest tests/                       # all tests
.venv310/bin/python -m pytest tests/test_golden_outputs.py # outputs on a synthetic day
```

The tests run on a local Spark session and need no cluster or credentials.
The tests of the study scripts are in `tests/benchmarks/`. When a change is
meant to alter the outputs, write new reference files with
`python tools/make_golden.py` and commit them with the change. Formatting and
linting: `black .` and `ruff check src airflow tools`.

## Environment variables

| Variable | Meaning |
|----------|---------|
| `OPDI_WAREHOUSE` | The warehouse of the `opensky` environment (default `s3a://eurocontrol/opdi`) |
| `OPDI_OSM_PBF` | Local OpenStreetMap extract for step 00b (default: the worldwide extract kept in the warehouse, or built from Geofabrik) |
| `OPDI_OSM_WORK_DIR` | Local folder where step 00b builds the worldwide extract (default `opdi-osm` in the temporary folder; needs about 40 GB free) |
| `OPDI_ADSC` | `1` merges ADS-C reports into the tracks (the same as `--adsc` of `opdi.orchestration`) |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` | Credentials for the OpenSky S3 storage (also read from a `.env` file) |
| `OSN_USERNAME`, `OSN_KEY` | OpenSky credentials for the MinIO download path of step 01 |
| `OPDI_BUCKET_QUOTA_GB` | Storage quota of the bucket, for the free-space check (default 200) |
| `OPDI_PUBLISHED_URL` | Where `opdi.published` reads the published files from |

## Package layout

```
src/opdi/
  config.py            settings of every step
  coverage.py          worldwide or a bounding box
  orchestration.py     one step of one day at a time (used by Airflow)
  periodrun.py         a period of days (run_period.py)
  runner.py, cli.py    a range of dates in one session (opdi run)
  ingestion/           step 01 (state vectors, ADS-C) and the external reference data
  reference/           step 00: H3 reference tables
  pipeline/            steps 02, 03, 04 and 04b; one module per event family
  cleaning/            step 02a
  output/              step 09 and the declared columns of the published files
  published.py         reading the published files, without Spark
  sql/                 Trino and DuckDB definitions of the published tables
  utils/               storage, Spark session, dates, geometry, H3
airflow/               the Airflow DAGs and their README
benchmarks/            the study scripts (not part of the package)
tests/                 the tests
```

## Licence and contact

MIT licence. EUROCONTROL Performance Review Unit, pru-support@eurocontrol.int,
<https://github.com/euctrl-pru/opdi>.

OPDI is built on data from the [OpenSky Network](https://opensky-network.org/),
[OurAirports](https://ourairports.com/) and
[OpenStreetMap](https://www.openstreetmap.org/), and uses the
[H3](https://h3geo.org/) hexagonal grid.
