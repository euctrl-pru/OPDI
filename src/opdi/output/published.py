"""Publishing one day of OPDI data.

For each day, this step writes two files into the published folder, each in
the folder of its day, partitioned by year and date of flight the way Hive,
DuckDB, pyarrow and Trino read it (``year=YYYY/dof=YYYY-MM-DD/``):

* ``flight_list/year=YYYY/dof=YYYY-MM-DD/flight_list_YYYYMMDD.parquet``: one row
  per flight whose track started that day. A track that lands and, after a
  stop on the ground, takes off again holds several flights (:mod:`opdi.pipeline.flight_legs`). They
  all have the day of their track, also a flight that started after
  midnight, so the flights of one track are always in one file.
* ``flight_events/year=YYYY/dof=YYYY-MM-DD/flight_events_YYYYMMDD.parquet``: one
  row per event of those flights. Each row carries the event's measurements
  as columns and the columns of its flight. A flight keeps all its events in the file of the day it
  started, also the events that happen after midnight. An event is stored
  under the day of its track, and the file of a day looks for the flights of
  its events in the flight lists of that day and of the days before and after
  it. An event whose flight is in none of those three (its flight is not in
  any flight list, or in the flight list of a day two or more days away) is
  published in the file of the day stored on the event, with empty (NULL)
  flight columns.

It also keeps two small files up to date: a monthly flight index
(``index/flight_index_YYYYMM.parquet``), which tells which file holds a flight,
and the catalogue (``catalogue.parquet``), with one row per published day.

The columns are declared in :mod:`opdi.output.schema`.

What the values look like:

* ``event_id`` is ``<flight_id>-E<nnnn>``, where ``nnnn`` counts the events of the
  flight in time order, with at least four digits (``-E0001``), so the ids of a
  flight sort in time order as text (ties are ordered by event type, then by the
  pipeline's own event id). The id identifies an event within one release.
  An event whose flight is in no flight list keeps the pipeline's own event
  id.
  The measurement ids of the classic views are the event id followed by a
  suffix, so they follow it. The pipeline's working tables keep their own
  hash ids.
* Positions are rounded to 5 decimals (about 1 m), altitudes to whole feet,
  and columns in nautical miles or degrees to 3 decimals. The numbers inside
  ``info`` are cut to three decimals (not rounded), except numbers with a
  positive exponent. The flight columns repeated on each event
  are rounded the same way as in the flight list. The rule is
  :func:`opdi.output.schema.published_decimals`.
* The two settings ``EventConfig.published_event_id_by_flight`` and
  ``EventConfig.published_values_rounded`` turn the first two points off;
  ``EventConfig.legacy()`` has both off.

How the files are written, so that readers can find rows quickly:

* Each file is a single Parquet file compressed with zstd at level 9. It
  keeps its ``dof`` column, so a file read on its own still has its date; a
  reader of the folders gets ``dof`` from the folder name too, with the same
  value, and ``year`` from the folder name only.
* Rows are sorted: the flight list by departure airport and first-seen time,
  the events by flight and time. Each row group (a block of rows that a reader
  can skip as a whole) holds about 100,000 rows, and its minimum and maximum
  values let a reader skip the blocks it does not need.
* Bloom filters (a compact test that tells a reader a value is certainly not in
  a block) are stored for the three identifiers a reader looks up one value
  of: the flight identifier, the aircraft address and the call sign. A filter
  is sized for the number of distinct values its block can hold: as many as
  the rows of a block in the flight list, and a tenth of that in the events
  file, where a flight has about ten events or more in a block. Columns
  with few distinct values, such as the airports and the event type, are
  stored with a dictionary (a list of the distinct values, which each row then
  refers to), and the dictionary already tells a reader which values a block
  holds.
* A file is first written completely under ``<release root>/_state/tmp/`` and
  then moved into place, so a reader never sees a partly written file. While
  a file is replaced it is missing for a moment, and between the two moves of
  a day a reader can see the new flight list beside the old events file.
  Publishing a day again replaces its files, its catalogue row and its index
  rows, and after a stop part way it ends in the correct state.
"""

import datetime as dt
import json
import os
import re
import subprocess
import uuid
from dataclasses import dataclass
from typing import Dict, Iterable, Optional, Sequence

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from opdi.output.schema import (
    CATALOGUE,
    EVENT_COLUMNS,
    FLIGHT_EVENTS,
    FLIGHT_INDEX,
    FLIGHT_LIST,
    INFO_LONG_NUMBER,
    MEASUREMENT_COLUMNS,
    RELEASE,
    Column,
    published_decimals,
)

FLIGHT_LIST_TABLE = "opdi_flight_list"
EVENTS_TABLE = "opdi_flight_events"
MEASUREMENTS_TABLE = "opdi_measurements"
#: The rows of the flights of tracks that hold several (step 04b,
#: :mod:`opdi.pipeline.flight_legs`). Absent when that step ran without
#: ``EventConfig.flight_list_one_row_per_flight``.
LEGS_TABLE = "opdi_flight_legs"

#: Number of rows in one row group of a published file.
ROW_GROUP_ROWS = 100_000

#: Upper limit on the size of a row group, in bytes. It is set high so that the
#: row count above decides where a row group ends.
_ROW_GROUP_MAX_BYTES = 1024 * 1024 * 1024

#: Level of the zstd compression of the published files (1 is fastest, 22
#: smallest). Level 9 gives smaller files than the default level 3 for a
#: moderate cost in writing time.
ZSTD_LEVEL = 9

#: The Parquet writer option that sets the zstd level.
_ZSTD_LEVEL_OPTION = "parquet.compression.codec.zstd.level"

#: A row group of the events file holds the events of about this many rows per
#: distinct flight, so a Bloom filter sized for ``rows // EVENTS_PER_FLIGHT``
#: distinct values is large enough. About 2,500 flights share a row group of
#: 100,000 events.
EVENTS_PER_FLIGHT = 10


def events_bloom_ndv(row_group_rows: int) -> int:
    """Distinct values to size the Bloom filters of the events file for."""
    return max(1, int(row_group_rows) // EVENTS_PER_FLIGHT)


FLIGHT_LIST_SORT = ("adep", "first_seen")
FLIGHT_EVENTS_SORT = ("flight_id", "event_time")
#: Columns that get a Bloom filter. Only identifiers with many distinct
#: values: for them a dictionary does not help a reader, and a Bloom filter
#: does.
FLIGHT_LIST_BLOOM = ("flight_id", "icao24", "flt_id")
FLIGHT_EVENTS_BLOOM = FLIGHT_LIST_BLOOM


def _ddl(columns: Iterable[Column]) -> str:
    return ", ".join(f"`{c.name}` {c.dtype}" for c in columns)


#: The two daily tables, each a folder of the published folder.
PUBLISHED_TABLES = ("flight_list", "flight_events")


def partition_folder(day: dt.date) -> str:
    """The partition folders of ``day``, ``year=YYYY/dof=YYYY-MM-DD``."""
    return f"year={day:%Y}/dof={day:%Y-%m-%d}"


def file_name(table: str, day: dt.date) -> str:
    """Name of ``table``'s file of ``day``, ``<table>_YYYYMMDD.parquet``."""
    return f"{table}_{day:%Y%m%d}.parquet"


@dataclass(frozen=True)
class PublishedLayout:
    """Where the published files of a release are.

    Attributes:
        root: The published folder, for example
            ``s3a://eurocontrol/opdi/v2.0.0/published``.
    """

    root: str

    @classmethod
    def for_storage(cls, storage) -> "PublishedLayout":
        """The published folder beside the pipeline's working tables."""
        return cls(f"{storage.base_path.rstrip('/')}/published")

    def day_folder(self, table: str, day: dt.date) -> str:
        """Folder of ``table``'s file of ``day``: ``<root>/<table>/year=YYYY/dof=YYYY-MM-DD``."""
        return f"{self.root}/{table}/{partition_folder(day)}"

    def flight_list(self, day: dt.date) -> str:
        """Path of the flight list file of ``day``."""
        return f"{self.day_folder('flight_list', day)}/{file_name('flight_list', day)}"

    def flight_events(self, day: dt.date) -> str:
        """Path of the flight events file of ``day``."""
        return f"{self.day_folder('flight_events', day)}/{file_name('flight_events', day)}"

    def legacy_flight_list(self, day: dt.date) -> str:
        """Where the flight list file of ``day`` was before the partition folders."""
        return f"{self.root}/flight_list/{file_name('flight_list', day)}"

    def legacy_flight_events(self, day: dt.date) -> str:
        """Where the flight events file of ``day`` was before the partition folders."""
        return f"{self.root}/flight_events/{file_name('flight_events', day)}"

    def flight_index(self, month: dt.date) -> str:
        """Path of the flight index of the month that contains ``month``."""
        return f"{self.root}/index/flight_index_{month:%Y%m}.parquet"

    @property
    def catalogue(self) -> str:
        """Path of the catalogue."""
        return f"{self.root}/catalogue.parquet"

    @property
    def state(self) -> str:
        """The progress folder beside the published folder, ``<release root>/_state``."""
        return f"{self.root.rstrip('/').rsplit('/', 1)[0]}/_state"

    @property
    def tmp(self) -> str:
        """Folder of the temporary files of publishing, ``<release root>/_state/tmp``.

        Outside the published folder, so a reader of the published folders
        never sees a temporary file, and in the same bucket, so moving a file
        from there into place stays a copy inside the storage.
        """
        return f"{self.state}/tmp"


# --- building the tables ----------------------------------------------------


def _rounded(df: DataFrame, info: bool = False) -> DataFrame:
    """``df`` with the columns of :func:`~opdi.output.schema.published_decimals` rounded.

    Args:
        df: Rows with published column names.
        info: Also cut the numbers in the ``info`` column to 3 decimals.
    """
    out = df
    for name in df.columns:
        places = published_decimals(name)
        if places is not None:
            out = out.withColumn(name, F.round(F.col(name), places))
    if info and "info" in df.columns:
        out = out.withColumn("info", F.regexp_replace(F.col("info"), INFO_LONG_NUMBER, "$1"))
    return out


def build_flight_list(flight_list: DataFrame, values_rounded: bool = True) -> DataFrame:
    """The published flight list from the pipeline's working flight list.

    Renames the columns to their published names, gives them their declared
    types and order, and adds the ``release`` column.

    Args:
        flight_list: Rows of the working table ``opdi_flight_list``.
        values_rounded: Round the values as
            :func:`~opdi.output.schema.published_decimals` says.

    Returns:
        The rows with the columns of :data:`~opdi.output.schema.FLIGHT_LIST`.

    Raises:
        ValueError: If a working column is missing, for example because the
            milestone columns have not been added yet (step 04b).
    """
    present = {c.upper() for c in flight_list.columns}
    wanted = [c for c in FLIGHT_LIST if c.name != "release"]
    missing = [c.source for c in wanted if c.source.upper() not in present]
    if missing:
        raise ValueError(
            f"the flight list is missing the column(s) {missing}; run steps 03 and "
            "04b for this day before publishing it."
        )
    built = flight_list.select(
        *[F.col(c.source).cast(c.dtype).alias(c.name) for c in wanted],
        F.lit(RELEASE).alias("release"),
    )
    return _rounded(built) if values_rounded else built


def _h3_res_5() -> F.Column:
    from opdi.pipeline.tracks import _geo_to_h3_cell

    return _geo_to_h3_cell(F.col("latitude"), F.col("longitude"), F.lit(5))


def build_flight_events(
    events: DataFrame,
    measurements: DataFrame,
    flight_list: DataFrame,
    event_id_by_flight: bool = True,
    values_rounded: bool = True,
) -> DataFrame:
    """The published flight events from the pipeline's working tables.

    Every event becomes one row. Its measurements become columns: an event
    without a measurement of some kind has NULL in that column, never 0, and
    an event with two values of one kind (which the pipeline does not write)
    gets the larger. The flight's columns are then added from the flight list, so each row can be
    used on its own.

    Args:
        events: Rows of the working table ``opdi_flight_events``.
        measurements: Rows of the working table ``opdi_measurements`` for the
            same events.
        flight_list: Rows of the working table ``opdi_flight_list`` that
            contain the events' flights. Extra flights do no harm.
        event_id_by_flight: Publish the id ``<flight_id>-E<nnnn>``, with ``nnnn``
            (at least four digits) counting the events of the flight by time,
            then type, then working id. Events without a flight in
            ``flight_list`` and the case of ``False`` keep the working id.
        values_rounded: Round the values as
            :func:`~opdi.output.schema.published_decimals` says, and cut the
            numbers in ``info`` to three decimals.

    Returns:
        The rows with the columns of :data:`~opdi.output.schema.FLIGHT_EVENTS`.
        The ``dof`` column is the date of the event's flight in the flight
        list, which is the day of the file it is published in. For an event
        whose flight is not in ``flight_list`` it is the date stored on the
        event.
    """
    # One value per event and type. The working table holds one row for
    # each; should a row ever be written twice with different values, the
    # largest is taken, so the result does not depend on the order in which
    # Spark reads the rows.
    measured = measurements.groupBy(F.col("milestone_id").alias("_milestone_id")).agg(
        *[
            F.max(F.when(F.col("type") == F.lit(c.source), F.col("value")))
            .cast("double")
            .alias(c.name)
            for c in MEASUREMENT_COLUMNS
        ]
    )

    flights = (
        build_flight_list(flight_list, values_rounded)
        .drop("release")
        .withColumnRenamed("dof", "_flight_dof")
        .withColumnRenamed("version", "flight_version")
        .withColumnRenamed("flight_id", "_flight_id")
        .dropDuplicates(["_flight_id"])
    )
    # An event is stored under its track. A track that holds several flights
    # has a row per flight (opdi.pipeline.flight_legs), and the event goes to
    # the flight whose division times enclose it; every other flight is its
    # track, without limits.
    has_legs = "TRACK_ID" in [c.upper() for c in flight_list.columns]
    if has_legs:
        from opdi.pipeline.flight_legs import event_in_leg

        limits = flight_list.select(
            F.col("ID").alias("_l_id"),
            F.coalesce(F.col("TRACK_ID"), F.col("ID")).alias("_track"),
            F.col("LEG_START").alias("_lo"),
            F.col("LEG_END").alias("_hi"),
        ).dropDuplicates(["_l_id"])
        flights = flights.join(limits, F.col("_flight_id") == F.col("_l_id"), "inner").drop("_l_id")
    else:
        flights = flights.withColumn("_track", F.col("_flight_id"))

    renamed = {"event_id": "id", "altitude_ft": "altitude"}
    event_part = events.select(
        *[
            F.col(renamed.get(c.name, c.name)).alias(c.name)
            for c in EVENT_COLUMNS
            if c.name != "h3_res_5"
        ],
        F.col("dof").alias("_event_dof"),
    ).withColumn("h3_res_5", _h3_res_5())

    on_flight = F.col("flight_id") == F.col("_track")
    if has_legs:
        on_flight = on_flight & event_in_leg(F.col("event_time"), F.col("_lo"), F.col("_hi"))
    joined = (
        event_part.join(measured, F.col("event_id") == F.col("_milestone_id"), "left")
        .join(flights, on_flight, "left")
        .withColumn("flight_id", F.coalesce(F.col("_flight_id"), F.col("flight_id")))
        .withColumn("dof", F.coalesce(F.col("_flight_dof"), F.col("_event_dof")))
        .withColumn("release", F.lit(RELEASE))
    )
    if event_id_by_flight:
        # The measurements were joined by the working id above. Only an event
        # matched to a flight-list row is numbered under its flight. An event
        # without a flight keeps its working id: it is numbered within one
        # file, and the same track can have such events in the files of
        # several days, which would repeat an id.
        matched = F.col("_flight_id").isNotNull()
        by_flight = Window.partitionBy("flight_id", matched).orderBy(
            "event_time", "type", "event_id"
        )
        joined = joined.withColumn(
            "event_id",
            F.when(
                matched,
                F.concat(
                    F.col("flight_id"),
                    F.lit("-E"),
                    F.format_string("%04d", F.row_number().over(by_flight)),
                ),
            ).otherwise(F.col("event_id")),
        )
    built = joined.select(*[F.col(c.name).cast(c.dtype).alias(c.name) for c in FLIGHT_EVENTS])
    return _rounded(built, info=True) if values_rounded else built


# --- writing ------------------------------------------------------------------


def _fs(spark: SparkSession, path: str):
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(path)
    return p.getFileSystem(spark._jsc.hadoopConfiguration()), p


class _Files:
    """The file operations of publishing, on any Hadoop file system.

    Every change to a published folder goes through :meth:`rename` and
    :meth:`delete`, so a test can make one of them fail and check that
    publishing again repairs the result.
    """

    def __init__(self, spark: SparkSession):
        self.spark = spark

    def exists(self, path: str) -> bool:
        fs, p = _fs(self.spark, path)
        return bool(fs.exists(p))

    def rename(self, source: str, target: str) -> None:
        fs, src = _fs(self.spark, source)
        _, dst = _fs(self.spark, target)
        fs.mkdirs(dst.getParent())
        if not fs.rename(src, dst):
            raise RuntimeError(f"could not move {source} to {target}")

    def delete(self, path: str, recursive: bool = False) -> None:
        fs, p = _fs(self.spark, path)
        if fs.exists(p):
            fs.delete(p, recursive)

    def list_names(self, folder: str) -> list:
        fs, p = _fs(self.spark, folder)
        if not fs.exists(p):
            return []
        return sorted(s.getPath().getName() for s in fs.listStatus(p))


def _exists(spark: SparkSession, path: str) -> bool:
    return _Files(spark).exists(path)


def _size(spark: SparkSession, path: str) -> int:
    fs, p = _fs(spark, path)
    return int(fs.getFileStatus(p).getLen())


def _rows(spark: SparkSession, path: str) -> int:
    """The number of rows of a Parquet file, read from its footer."""
    return spark.read.parquet(path).count()


def write_temporary_file(
    df: DataFrame,
    folder: str,
    sort_by: Sequence[str] = (),
    bloom_filters: Sequence[str] = (),
    row_group_rows: int = ROW_GROUP_ROWS,
    bloom_expected_ndv: Optional[int] = None,
    zstd_level: int = ZSTD_LEVEL,
) -> str:
    """Write ``df`` as exactly one Parquet file into the new folder ``folder``.

    Args:
        df: The rows to write.
        folder: A folder that does not exist yet; it is created.
        sort_by: Columns to sort the rows by.
        bloom_filters: Columns to store a Bloom filter for. These columns are
            stored without a dictionary; every other column keeps one.
        row_group_rows: Number of rows per row group.
        bloom_expected_ndv: Distinct values per row group to size each Bloom
            filter for. The default is ``row_group_rows``, the most a row
            group can hold. A filter sized for fewer values is smaller and
            has a higher chance of a false positive when the group holds more.
        zstd_level: Level of the zstd compression.

    Returns:
        The path of the file written.

    Raises:
        RuntimeError: If the folder does not end up holding exactly one file.
    """
    spark = df.sparkSession
    ndv = row_group_rows if bloom_expected_ndv is None else bloom_expected_ndv
    out = df.coalesce(1)
    if sort_by:
        out = out.sortWithinPartitions(*sort_by)
    writer = (
        out.write.mode("overwrite")
        .option("compression", "zstd")
        .option(_ZSTD_LEVEL_OPTION, str(int(zstd_level)))
        .option("parquet.block.row.count.limit", str(int(row_group_rows)))
        .option("parquet.block.size", str(_ROW_GROUP_MAX_BYTES))
    )
    for c in bloom_filters:
        # The Parquet writer leaves out the Bloom filter of a column that is
        # stored with a dictionary, so the dictionary is turned off for these
        # columns to make sure every row group has its filter. The expected
        # number of distinct values sizes the filter: a row group cannot hold
        # more distinct values than rows, which is the default.
        writer = writer.option(f"parquet.bloom.filter.enabled#{c}", "true")
        writer = writer.option(f"parquet.bloom.filter.expected.ndv#{c}", str(int(ndv)))
        writer = writer.option(f"parquet.enable.dictionary#{c}", "false")
    writer.parquet(folder)

    parts = [
        name
        for name in _Files(spark).list_names(folder)
        if name.startswith("part-") and name.endswith(".parquet")
    ]
    if len(parts) != 1:
        raise RuntimeError(f"expected one data file in {folder}, found {len(parts)}")
    return f"{folder}/{parts[0]}"


def _aside(path: str, tmp_root: str) -> str:
    """Where the old file at ``path`` is kept while the new one replaces it."""
    return f"{tmp_root}/aside/{path.rsplit('/', 1)[1]}"


def recover(files: _Files, path: str, tmp_root: str) -> None:
    """Finish a replacement of ``path`` that stopped part way.

    When an old file was moved aside and the new one never arrived, the old
    file is put back. When both are there, the old one is removed.
    """
    aside = _aside(path, tmp_root)
    if not files.exists(aside):
        return
    if files.exists(path):
        files.delete(aside)
    else:
        files.rename(aside, path)


def replace_file(files: _Files, new: str, path: str, tmp_root: str) -> None:
    """Move the file ``new`` to ``path``, replacing the file already there.

    The old file is first moved aside (under ``tmp_root``), then the new one
    is moved in, and only then is the old one removed. When moving the new
    file in fails, the old one is moved back. ``path`` is therefore missing
    only for the short time between the two moves.
    """
    recover(files, path, tmp_root)
    aside = _aside(path, tmp_root)
    had_old = files.exists(path)
    if had_old:
        files.rename(path, aside)
    try:
        files.rename(new, path)
    except Exception:
        if had_old and not files.exists(path):
            files.rename(aside, path)
        raise
    if had_old:
        files.delete(aside)


def _tmp_folder(tmp_root: str, label: str) -> str:
    return f"{tmp_root}/{label}-{uuid.uuid4().hex}"


def write_single_file(
    df: DataFrame,
    path: str,
    sort_by: Sequence[str] = (),
    bloom_filters: Sequence[str] = (),
    row_group_rows: int = ROW_GROUP_ROWS,
    tmp_root: Optional[str] = None,
    bloom_expected_ndv: Optional[int] = None,
    zstd_level: int = ZSTD_LEVEL,
) -> None:
    """Write ``df`` as exactly one Parquet file at ``path``.

    The rows are written into a new temporary folder first, under
    ``tmp_root`` (by default beside ``path``), with a name of its own so that
    two writers never share it. The single file found there then replaces
    any file at ``path`` (see :func:`replace_file`), and the temporary
    folder is removed. An empty frame gives an empty file that still has all
    the columns.

    Args:
        df: The rows to write.
        path: The final file path.
        sort_by: Columns to sort the rows by.
        bloom_filters: Columns to store a Bloom filter for.
        row_group_rows: Number of rows per row group.
        tmp_root: Folder for the temporary files.
        bloom_expected_ndv: See :func:`write_temporary_file`.
        zstd_level: Level of the zstd compression.

    Raises:
        RuntimeError: If the temporary folder does not hold exactly one file.
    """
    files = _Files(df.sparkSession)
    if tmp_root is None:
        tmp_root = path.rsplit("/", 1)[0] + "/_tmp"
    folder = _tmp_folder(tmp_root, path.rsplit("/", 1)[1])
    try:
        part = write_temporary_file(
            df, folder, sort_by, bloom_filters, row_group_rows, bloom_expected_ndv, zstd_level
        )
        replace_file(files, part, path, tmp_root)
    finally:
        files.delete(folder, True)


# --- one publisher at a time ------------------------------------------------------

#: Name of the lock file, in ``<release root>/_state/``.
LOCK_NAME = "publish.lock"

#: Age in hours after which a lock is reported as left behind by a stopped
#: run. Publishing one day takes minutes; the Airflow tasks stop after six
#: hours at most.
STALE_LOCK_HOURS = 6.0

#: The command that removes a lock left behind.
CLEAR_LOCK_COMMAND = "python -m opdi.orchestration clear-lock"


class PublishLockedError(RuntimeError):
    """Another publish holds the lock of the release, or a stopped one left it."""


def _lock_path(layout: PublishedLayout) -> str:
    return f"{layout.state}/{LOCK_NAME}"


def _read_lock(spark: SparkSession, path: str) -> dict:
    import json

    fs, p = _fs(spark, path)
    stream = fs.open(p)
    try:
        scanner = spark._jvm.java.util.Scanner(stream, "UTF-8").useDelimiter("\\A")
        text = scanner.next() if scanner.hasNext() else ""
    finally:
        stream.close()
    try:
        return json.loads(text)
    except ValueError:
        return {}


class PublishLock:
    """Hold the lock of a release while publishing.

    The lock is a file, ``<release root>/_state/publish.lock``, created only
    when no such file exists. A second publish into the same release fails
    while it is there. A lock older than :data:`STALE_LOCK_HOURS` is reported
    with the command that removes it (:data:`CLEAR_LOCK_COMMAND`); it is
    never removed without that command, because the run that holds it may
    still be writing.

    Used as ``with PublishLock(spark, layout): ...``.
    """

    def __init__(self, spark: SparkSession, layout: PublishedLayout):
        self.spark = spark
        self.layout = layout
        self.path = _lock_path(layout)

    def __enter__(self):
        """Take the lock, or raise :class:`PublishLockedError`."""
        import json
        import socket

        now = dt.datetime.now(dt.timezone.utc)
        fs, p = _fs(self.spark, self.path)
        fs.mkdirs(p.getParent())
        body = json.dumps(
            {"host": socket.gethostname(), "pid": os.getpid(), "since": now.isoformat()}
        )
        try:
            out = fs.create(p, False)
        except Exception as exc:  # noqa: BLE001 - the file exists: someone holds it
            holder = _read_lock(self.spark, self.path) if fs.exists(p) else {}
            raise PublishLockedError(self._message(holder, now)) from exc
        try:
            out.write(bytearray(body.encode("utf-8")))
        finally:
            out.close()
        # The lock is held: temporary folders left by a publish that stopped
        # are removed. The old files kept aside are not: they are put back by
        # the next replacement of their file (see recover).
        files = _Files(self.spark)
        for name in files.list_names(self.layout.tmp):
            if name != "aside":
                files.delete(f"{self.layout.tmp}/{name}", True)
        return self

    def _message(self, holder: dict, now: dt.datetime) -> str:
        since = holder.get("since")
        age = None
        if since:
            try:
                age = (now - dt.datetime.fromisoformat(since)).total_seconds() / 3600
            except ValueError:
                age = None
        who = f"host {holder.get('host', '?')}, process {holder.get('pid', '?')}"
        if age is None or age >= STALE_LOCK_HOURS:
            return (
                f"the lock {self.path} ({who}, since {since or 'an unknown time'}) is older "
                f"than {STALE_LOCK_HOURS:g} hours: a publish probably stopped without "
                "removing it. Check that no OPDI command is still running, then remove it "
                f"with: {CLEAR_LOCK_COMMAND} (with the same --warehouse)"
            )
        return (
            f"another publish holds the lock {self.path} ({who}, since {since}, "
            f"{age * 60:.0f} minutes ago). Run one publish at a time."
        )

    def __exit__(self, *exc):
        """Release the lock, also when publishing failed."""
        fs, p = _fs(self.spark, self.path)
        if fs.exists(p):
            fs.delete(p, False)
        return False


def clear_lock(spark: SparkSession, layout: PublishedLayout) -> bool:
    """Remove the publish lock of a release. Returns whether there was one."""
    files = _Files(spark)
    path = _lock_path(layout)
    if not files.exists(path):
        return False
    files.delete(path)
    return True


# --- index and catalogue ------------------------------------------------------


def _month_files(spark: SparkSession, layout: PublishedLayout, month: dt.date) -> list:
    """The flight list files of the month that contains ``month``."""
    year = f"{layout.root}/flight_list/year={month:%Y}"
    fs, p = _fs(spark, year)
    if not fs.exists(p):
        return []
    prefix = f"dof={month:%Y-%m}-"
    found = []
    for day in fs.listStatus(p):
        if not (day.isDirectory() and day.getPath().getName().startswith(prefix)):
            continue
        folder = f"{year}/{day.getPath().getName()}"
        found.extend(
            f"{folder}/{s.getPath().getName()}"
            for s in fs.listStatus(day.getPath())
            if s.isFile() and s.getPath().getName().endswith(".parquet")
        )
    return sorted(found)


#: The part of a flight list file's path that the index stores: the path
#: relative to the published folder.
_INDEX_FILE_PATTERN = r"(flight_list/year=[0-9]{4}/dof=[0-9]{4}-[0-9]{2}-[0-9]{2}/[^/]+)$"


def update_index(spark: SparkSession, layout: PublishedLayout, month: dt.date) -> int:
    """Rebuild the flight index of the month that contains ``month``.

    The index is built again from every published flight list file of that
    month, so it never holds a flight twice.

    Args:
        spark: The Spark session.
        layout: Where the published files are.
        month: Any day of the month.

    Returns:
        The number of flights in the index.
    """
    files = _month_files(spark, layout, month)
    names = [c.name for c in FLIGHT_INDEX if c.name != "file"]
    if files:
        index = spark.read.parquet(*files).select(
            *names,
            F.regexp_extract(F.col("_metadata.file_path"), _INDEX_FILE_PATTERN, 1).alias("file"),
        )
    else:
        index = spark.createDataFrame([], _ddl(FLIGHT_INDEX))
    index = index.select(*[F.col(c.name).cast(c.dtype) for c in FLIGHT_INDEX])
    write_single_file(
        index,
        layout.flight_index(month),
        sort_by=("flight_id",),
        bloom_filters=("flight_id", "icao24", "flt_id"),
        tmp_root=layout.tmp,
    )
    return spark.read.parquet(layout.flight_index(month)).count()


def update_catalogue(
    spark: SparkSession,
    layout: PublishedLayout,
    day: dt.date,
    counts: Dict,
    commit: str,
) -> None:
    """Write the catalogue row of ``day``, replacing any earlier row for it.

    Args:
        spark: The Spark session.
        layout: Where the published files are.
        day: The published day.
        counts: The day's figures, as returned by :func:`publish_day`.
        commit: Identifier of the software version that published the day.
    """
    row = (
        day,
        int(counts["flights"]),
        int(counts["events"]),
        counts["first_event"],
        counts["last_event"],
        int(counts["flight_list_bytes"]),
        int(counts["flight_events_bytes"]),
        RELEASE,
        counts["flight_list_version"],
        list(counts["event_versions"]),
        commit,
        # With its zone, so that Spark stores this instant whatever the zone
        # of the machine.
        dt.datetime.now(dt.timezone.utc),
    )
    new = spark.createDataFrame([row], _ddl(CATALOGUE))
    if _exists(spark, layout.catalogue):
        old = spark.read.parquet(layout.catalogue).filter(F.col("day") != F.lit(day))
        new = old.select(*[c.name for c in CATALOGUE]).unionByName(new)
    write_single_file(new, layout.catalogue, sort_by=("day",), tmp_root=layout.tmp)


# --- moving to the partitioned layout -------------------------------------------


def _legacy_days(files: _Files, layout: PublishedLayout, table: str) -> list:
    """The days that still have a file of ``table`` in the flat layout."""
    pattern = re.compile(rf"^{table}_(\d{{8}})\.parquet$")
    days = []
    for name in files.list_names(f"{layout.root}/{table}"):
        match = pattern.match(name)
        if match:
            days.append(dt.datetime.strptime(match.group(1), "%Y%m%d").date())
    return days


def _stale_index_months(spark, files: _Files, layout: PublishedLayout) -> set:
    """The months whose index has a ``file`` that is not in the partition folders."""
    pattern = re.compile(r"^flight_index_(\d{6})\.parquet$")
    stale = set()
    for name in files.list_names(f"{layout.root}/index"):
        match = pattern.match(name)
        if not match:
            continue
        month = dt.datetime.strptime(match.group(1), "%Y%m").date()
        index = spark.read.parquet(layout.flight_index(month))
        if index.filter(~F.col("file").rlike(_INDEX_FILE_PATTERN)).limit(1).count():
            stale.add(month)
    return stale


def migrate_to_hive(spark: SparkSession, layout: PublishedLayout, dry_run: bool = False) -> Dict:
    """Move the files of the flat layout into the partition folders.

    Before the partition folders, a day's files were
    ``<table>/<table>_YYYYMMDD.parquet``. Each such file of the flight list
    and the flight events is moved, under the same name, to
    ``<table>/year=YYYY/dof=YYYY-MM-DD/``; its content is not read or
    rewritten. The monthly index of every month that had a file moved is
    then rebuilt, so that its ``file`` column holds the new paths.

    Running it again is safe. When a file is already at its new place and
    gone from the old one, there is nothing to do. When it is at both (a move
    that stopped part way, as a move on S3 is a copy and then a delete), the
    old one is removed if both have the same size; otherwise it stops and
    names the two files, so that someone can look at them. An index whose
    paths are still flat is rebuilt too, also when no file moves in this
    run (a run that stopped after its moves and before the indexes).

    The publish lock is held while files move, so a publish never runs at
    the same time. A dry run takes no lock, moves nothing and reports what
    would move.

    Args:
        spark: The Spark session.
        layout: Where the published files are.
        dry_run: Only report what would be moved.

    Returns:
        ``moved`` (files moved, or that would be), ``skipped`` (files already
        at their new place, whose old copy was removed), ``months`` (the
        months whose index was rebuilt, as ``YYYY-MM``) and ``left`` (files
        still in the flat layout afterwards).

    Raises:
        RuntimeError: If a file is in both places with different sizes.
        PublishLockedError: If a publish holds the lock.
    """
    files = _Files(spark)
    if dry_run:
        return _migrate(spark, files, layout, dry_run=True)
    with PublishLock(spark, layout):
        return _migrate(spark, files, layout, dry_run=False)


def _migrate(spark, files: _Files, layout: PublishedLayout, dry_run: bool) -> Dict:
    moved, skipped, months = 0, 0, set()
    for table in PUBLISHED_TABLES:
        table_moved = 0
        for day in _legacy_days(files, layout, table):
            source = getattr(layout, f"legacy_{table}")(day)
            target = getattr(layout, table)(day)
            if files.exists(target):
                if _size(spark, source) != _size(spark, target):
                    raise RuntimeError(
                        f"{source} is also at its new place {target}, with a different size: "
                        "check which one is right, remove the other and run the migration again."
                    )
                if not dry_run:
                    files.delete(source)
                skipped += 1
            else:
                if not dry_run:
                    files.rename(source, target)
                table_moved += 1
            months.add(day.replace(day=1))
        moved += table_moved
        print(f"  {table}: {table_moved} file(s) {'to move' if dry_run else 'moved'}")
    rebuilt = []
    if not dry_run:
        # Also the indexes a run that stopped after its moves left with flat paths.
        rebuilt = sorted(months | _stale_index_months(spark, files, layout))
        for month in rebuilt:
            update_index(spark, layout, month)
            print(f"  index of {month:%Y-%m} rebuilt")
    left = []
    if not dry_run:
        for t in PUBLISHED_TABLES:
            left += [getattr(layout, f"legacy_{t}")(d) for d in _legacy_days(files, layout, t)]
    return {
        "moved": moved,
        "skipped": skipped,
        "months": [f"{m:%Y-%m}" for m in rebuilt],
        "left": left,
    }


# --- one day ----------------------------------------------------------------


def _day_rows(storage, table: str, column: str, first: dt.date, last: dt.date) -> DataFrame:
    if not storage.table_exists(table):
        raise ValueError(f"the working table {table} does not exist; run the pipeline first.")
    df = storage.read_table(table)
    if first == last:
        return df.filter(F.col(column) == F.lit(first))
    return df.filter(F.col(column).between(F.lit(first), F.lit(last)))


def _with_flight_rows(storage, flight_list: DataFrame, first: dt.date, last: dt.date):
    """``flight_list`` with the flight rows of :data:`LEGS_TABLE` in place of their track's row.

    See :func:`opdi.pipeline.flight_legs.with_flight_rows`. Without that
    table the rows are returned with the columns it adds.
    """
    from opdi.pipeline.flight_legs import with_flight_rows

    legs = None
    if storage.table_exists(LEGS_TABLE):
        legs = _day_rows(storage, LEGS_TABLE, "DOF", first, last)
    return with_flight_rows(flight_list, legs)


def _day_events(storage, day: dt.date):
    """The working events and measurements published in ``day``'s file.

    The working tables store each event under a date of their own, which can
    be one day earlier or later than the date of its flight in the flight
    list. The file of ``day`` therefore takes, from the three days around it,
    every event whose flight is in ``day``'s flight list, plus the events
    stored under ``day`` whose flight is in none of the three days' flight
    lists.

    Returns:
        The events, their measurements and the flight-list rows of the three
        days.
    """
    one_day = dt.timedelta(days=1)
    first, last = day - one_day, day + one_day
    nearby_flights = _with_flight_rows(
        storage, _day_rows(storage, FLIGHT_LIST_TABLE, "DOF", first, last), first, last
    )
    events = _day_rows(storage, EVENTS_TABLE, "dof", first, last)
    measurements = _day_rows(storage, MEASUREMENTS_TABLE, "dof", first, last)

    # The day of a track: the flights of a track that holds several share it.
    flight_days = nearby_flights.select(
        F.col("TRACK_ID").alias("_flight_id"), F.col("DOF").alias("_flight_dof")
    ).dropDuplicates(["_flight_id"])
    chosen = (
        events.join(flight_days, F.col("flight_id") == F.col("_flight_id"), "left")
        .filter(
            (F.col("_flight_dof") == F.lit(day))
            | (F.col("_flight_dof").isNull() & (F.col("dof") == F.lit(day)))
        )
        .drop("_flight_id", "_flight_dof")
    )
    chosen_ids = chosen.select(F.col("id").alias("_event_id")).distinct()
    chosen_measurements = measurements.join(
        chosen_ids, F.col("milestone_id") == F.col("_event_id"), "left_semi"
    )
    return chosen, chosen_measurements, nearby_flights


def publish_day(
    spark: SparkSession,
    storage,
    day: dt.date,
    layout: PublishedLayout,
    commit: str,
    row_group_rows: int = ROW_GROUP_ROWS,
    allow_empty: bool = False,
    event_id_by_flight: bool = True,
    values_rounded: bool = True,
) -> Dict:
    """Publish the flights of the tracks that started on ``day``.

    A flight of a track that holds several has the day of its track, also
    when it started on the next day (:mod:`opdi.pipeline.flight_legs`).

    Reads the day's rows of the working tables and writes the day's flight
    list and flight events files (the events of exactly the flights in the
    flight list file, see :func:`_day_events`), then rebuilds the month's
    flight index and replaces the day's catalogue row.

    Both files are first written to temporary files under
    :attr:`PublishedLayout.tmp`. Only when both are complete are they moved
    into place, one after the other (see :func:`replace_file`). A file is
    therefore missing for a moment while it is replaced, and for that moment
    a reader can see the new flight list beside the old events file. When
    publishing stops part way, publishing the day again ends in the correct
    state.

    Args:
        spark: The Spark session.
        storage: The pipeline's storage (:class:`opdi.utils.storage.StorageManager`),
            used to read the working tables.
        day: The day to publish.
        layout: Where the published files go.
        commit: Identifier of the software version that publishes the day.
        row_group_rows: Number of rows per row group.
        allow_empty: Replace a published file that has rows with an empty
            one. Without it, that is refused.
        event_id_by_flight: Publish the event ids as ``<flight_id>-E<nnnn>``
            (:attr:`opdi.config.EventConfig.published_event_id_by_flight`).
        values_rounded: Round the published values
            (:attr:`opdi.config.EventConfig.published_values_rounded`).

    Returns:
        The day's figures: ``flights``, ``events``, ``first_event``,
        ``last_event``, ``flight_list_bytes``, ``flight_events_bytes``,
        ``flight_list_version``, ``event_versions`` and ``index_flights`` (the
        number of flights in the month's index).

    Raises:
        ValueError: If the day's flight list has rows but no working event is
            stored under the day (the events were removed, or step 04 did not
            run), if a published file with rows would be replaced by an empty
            one and ``allow_empty`` is not set, or if the session's time zone
            is not UTC.
            A day whose files are still in the flat layout of before the
            partition folders is refused too (see :func:`migrate_to_hive`).
        PublishLockedError: If another publish into the same release holds the
            lock, or a stopped one left it (see :class:`PublishLock`).
    """
    zone = spark.conf.get("spark.sql.session.timeZone")
    if zone not in ("UTC", "Etc/UTC", "Z", "+00:00"):
        raise ValueError(
            f"the Spark session works in the time zone {zone!r}, not UTC: the days of the "
            "published files would not be UTC days. Create the session with "
            "opdi.utils.spark_helpers.SparkSessionManager, or set "
            "spark.sql.session.timeZone to UTC."
        )
    with PublishLock(spark, layout):
        return _publish_day(
            spark,
            storage,
            day,
            layout,
            commit,
            row_group_rows,
            allow_empty,
            event_id_by_flight,
            values_rounded,
        )


def _publish_day(
    spark,
    storage,
    day,
    layout,
    commit,
    row_group_rows,
    allow_empty,
    event_id_by_flight=True,
    values_rounded=True,
) -> Dict:
    files = _Files(spark)
    legacy = [
        getattr(layout, f"legacy_{t}")(day)
        for t in PUBLISHED_TABLES
        if files.exists(getattr(layout, f"legacy_{t}")(day))
    ]
    if legacy:
        # Publishing beside it would leave the day in two places, and the
        # check against an empty file below would not see the file it protects.
        raise ValueError(
            f"{day} is still published in the flat layout ({', '.join(legacy)}). Move the "
            "published files into the partition folders first, with: "
            f"python -m opdi.orchestration migrate-hive"
        )
    flight_rows = _with_flight_rows(
        storage, _day_rows(storage, FLIGHT_LIST_TABLE, "DOF", day, day), day, day
    )
    event_rows, measurement_rows, nearby_flights = _day_events(storage, day)

    flights_count = flight_rows.count()
    if flights_count:
        stored = _day_rows(storage, EVENTS_TABLE, "dof", day, day).limit(1).count()
        if not stored:
            raise ValueError(
                f"the flight list of {day} has {flights_count:,} flights, but the working "
                f"events of that day ({EVENTS_TABLE} dof={day}) are missing: they were "
                "removed, or step 04 did not run. Publishing now would give a flight "
                "events file without them. Build the day again with: "
                f"python -m opdi.orchestration day --day {day} --force"
            )

    targets = {"flight_list": layout.flight_list(day), "flight_events": layout.flight_events(day)}
    for path in targets.values():
        recover(files, path, layout.tmp)

    folder = _tmp_folder(layout.tmp, f"publish-{day:%Y%m%d}")
    try:
        new = {
            "flight_list": write_temporary_file(
                build_flight_list(flight_rows, values_rounded),
                f"{folder}/flight_list",
                sort_by=FLIGHT_LIST_SORT,
                bloom_filters=FLIGHT_LIST_BLOOM,
                row_group_rows=row_group_rows,
            ),
            "flight_events": write_temporary_file(
                build_flight_events(
                    event_rows,
                    measurement_rows,
                    nearby_flights,
                    event_id_by_flight,
                    values_rounded,
                ),
                f"{folder}/flight_events",
                sort_by=FLIGHT_EVENTS_SORT,
                bloom_filters=FLIGHT_EVENTS_BLOOM,
                row_group_rows=row_group_rows,
                bloom_expected_ndv=events_bloom_ndv(row_group_rows),
            ),
        }
        if not allow_empty:
            for name, path in targets.items():
                if files.exists(path) and _rows(spark, new[name]) == 0:
                    old_rows = _rows(spark, path)
                    if old_rows:
                        raise ValueError(
                            f"refusing to replace {path} ({old_rows:,} rows) with an empty "
                            f"file: the working tables hold no {name.replace('_', ' ')} "
                            f"for {day}. If the day really is empty, publish it with "
                            "allow_empty=True (--allow-empty on the command line)."
                        )
        for name, path in targets.items():
            replace_file(files, new[name], path, layout.tmp)
    finally:
        files.delete(folder, True)

    # The figures are read back from the written files, which is cheap and
    # describes exactly what was published.
    fl = spark.read.parquet(layout.flight_list(day))
    ev = spark.read.parquet(layout.flight_events(day))
    fl_versions = sorted(
        r["version"] for r in fl.select("version").distinct().collect() if r["version"] is not None
    )
    ev_stats = ev.agg(
        F.count(F.lit(1)).alias("n"),
        F.min("event_time").alias("first"),
        F.max("event_time").alias("last"),
        F.sort_array(F.collect_set("version")).alias("versions"),
    ).collect()[0]
    counts = {
        "flights": fl.count(),
        "events": int(ev_stats["n"]),
        "first_event": ev_stats["first"],
        "last_event": ev_stats["last"],
        "flight_list_bytes": _size(spark, layout.flight_list(day)),
        "flight_events_bytes": _size(spark, layout.flight_events(day)),
        "flight_list_version": ",".join(fl_versions) if fl_versions else None,
        "event_versions": list(ev_stats["versions"] or []),
    }

    counts["index_flights"] = update_index(spark, layout, day)
    update_catalogue(spark, layout, day, counts, commit)
    return counts


def _git_head(folder: str) -> Optional[str]:
    """The commit checked out in ``folder``, or ``None`` when git cannot tell."""
    try:
        out = subprocess.run(
            ["git", "rev-parse", "HEAD"],
            cwd=folder,
            capture_output=True,
            text=True,
            timeout=10,
            check=True,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    return out.stdout.strip() or None


def _installed_commit() -> Optional[str]:
    """The commit pip recorded when it installed the package, if any.

    pip writes ``direct_url.json`` next to the package's metadata. For an
    install from git (``pip install "opdi @ git+https://..."``, as in the
    container image) it holds the exact commit; for an install from a local
    folder it holds the folder, which may be a git checkout.
    """
    try:
        from importlib.metadata import PackageNotFoundError, distribution

        text = distribution("opdi").read_text("direct_url.json")
    except (ImportError, PackageNotFoundError):
        return None
    if not text:
        return None
    try:
        info = json.loads(text)
    except ValueError:
        return None
    commit = (info.get("vcs_info") or {}).get("commit_id")
    if commit:
        return commit
    url = info.get("url") or ""
    if url.startswith("file://"):
        return _git_head(url[len("file://") :])
    return None


def pipeline_commit() -> str:
    """Identifier of the OPDI software version that is running.

    In order: the ``OPDI_COMMIT`` environment variable when it is set; git,
    when the package runs from a git checkout; the commit pip recorded when
    it installed the package (an install from git, as in the container
    image, or from a local checkout); otherwise ``"unknown"``.
    """
    env = os.environ.get("OPDI_COMMIT")
    if env:
        return env
    return (
        _git_head(os.path.dirname(os.path.abspath(__file__)))
        or _installed_commit()
        or "unknown"
    )


def publish_range(
    spark: SparkSession,
    config,
    start: dt.date,
    end: dt.date,
    layout: Optional[PublishedLayout] = None,
) -> None:
    """Publish every day from ``start`` to ``end``, both included.

    Args:
        spark: The Spark session.
        config: The pipeline configuration.
        start: First day.
        end: Last day.
        layout: Where the published files go. By default, the ``published``
            folder beside the working tables.
    """
    from opdi.utils.storage import StorageManager

    storage = StorageManager(spark, config)
    layout = layout or PublishedLayout.for_storage(storage)
    commit = pipeline_commit()
    day = start
    while day <= end:
        counts = publish_day(
            spark,
            storage,
            day,
            layout,
            commit,
            event_id_by_flight=config.events.published_event_id_by_flight,
            values_rounded=config.events.published_values_rounded,
        )
        print(
            f"  published {day}: {counts['flights']:,} flights, "
            f"{counts['events']:,} events -> {layout.root}"
        )
        day += dt.timedelta(days=1)
