"""Run the OPDI pipeline one step and one day at a time.

A scheduler such as Airflow runs the pipeline as a chain of small units: one
step (for example step 02, track building) for one day. This module runs one
such unit and is meant to be called as a command::

    python -m opdi.orchestration reference                       # step 00, once
    python -m opdi.orchestration step --step 02 --day 2026-06-14  # one step, one day
    python -m opdi.orchestration day --day 2026-06-14             # every step of a day
    python -m opdi.orchestration check-space --min-free-gb 32
    python -m opdi.orchestration prune --day 2026-06-14
    python -m opdi.orchestration prune --day 2026-06-14 --drop-published-working
    python -m opdi.orchestration clear-lock                       # after a stopped publish
    python -m opdi.orchestration migrate-hive [--dry-run]         # published files -> year=/dof=
    python -m opdi.orchestration publish-public [--dry-run]       # last months -> public bucket
    python -m opdi.orchestration plan --start 2025-01-01 --end 2026-11-09

Each command ends with exit code 0 when it succeeded and 1 when it failed.

Every unit keeps its state in the warehouse, not on the machine that runs it:
a finished unit is recorded under ``<release root>/_state/done/``, so running
the same command again skips it, on any machine. ``--force`` runs it again.
Steps 00 and 01 are the exceptions: they check their tables or folders at
every run and build only what is missing.

Before a step runs, the day folders it reads are checked (see
:func:`step_inputs`). A single ``step`` whose input is gone refuses, with the
command that builds the day again; ``day`` starts the day again from step 01
and clears the marks from the step that writes the missing folder. A day
that has started but is not published keeps every folder it reads: neither
:func:`prune_internal` nor the step 01 of another day removes them.

The days are processed by the date of the flight: day D holds the flights
first seen on D. Building day D reads the position reports of D-1 to D+1, so a
day can be processed only once the following day is complete.

The functions here import Spark only when they need it, so the module can be
imported to plan days without Spark installed.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
import time
import traceback
from datetime import date, datetime, timedelta, timezone
from typing import Sequence

#: The steps of one day, in the order they run.
#:
#: * 01: fetch the position reports (state vectors) of D-1 to D+1.
#: * 02: build tracks: split the reports into one sequence per flight.
#: * 02a: clean the tracks (remove values that cannot be trusted).
#: * 03: build the flight list (departure and destination airports).
#: * 04: detect the flight events and their measurements.
#: * 04b: add the main milestones (for example take-off time) to the flight list.
#: * 09: publish the day's flight list and flight events files.
DAY_STEPS = ("01", "02", "02a", "03", "04", "04b", "09")

#: Day steps that read the reference tables. Publishing (09) reads only the
#: working tables, so it can run where no reference table exists.
STEPS_NEEDING_REFERENCE = ("01", "02", "02a", "03", "04", "04b")

#: The step that builds the reference tables (airports, runways, aircraft). It
#: runs once, not per day, and builds only the tables that are missing or
#: empty, also after it has finished once.
REFERENCE_STEP = "00"

#: Internal tables that may be removed once a day is published, with the
#: column their files are split by (one folder per day). Nothing else is ever
#: removed.
INTERNAL_TABLES: dict[str, str] = {
    "osn_statevectors_v2": "event_time_day",
    "osn_tracks": "dof",
    "osn_tracks_clean": "dof",
}

#: Working tables of events and measurements, with the column their files are
#: split by. They are kept by default, so a published day can be published
#: again without being rebuilt. With ``--drop-published-working`` the day
#: folders of days that are already published, and lie outside a window of
#: :data:`DEFAULT_WORKING_KEEP_DAYS` days, are removed. The working flight
#: list (``opdi_flight_list``) is never removed: building a later day reads
#: it. ``opdi_flight_events_rejected`` holds the events step 04 removed with
#: its plausibility checks; it is kept and removed with the events.
WORKING_TABLES: dict[str, str] = {
    "opdi_flight_events": "dof",
    "opdi_measurements": "dof",
    "opdi_flight_events_rejected": "dof",
}

#: Days of working events and measurements kept on each side of the day just
#: published when ``--drop-published-working`` is used.
DEFAULT_WORKING_KEEP_DAYS = 7

#: Days of internal tables kept around the day just published by
#: :func:`prune_internal`. With 2, the folders from one day before it to two
#: days after it stay (D-1 to D+2): they hold the position reports the next
#: day reads, in whichever order the days are processed. Everything further
#: away is removed.
DEFAULT_KEEP_DAYS = 2

#: Storage quota of the bucket, in GB (10^9 bytes), used to work out the free
#: space on S3, which has no free-space figure of its own. Replaced by the
#: ``OPDI_BUCKET_QUOTA_GB`` environment variable.
DEFAULT_QUOTA_GB = 200.0
QUOTA_VARIABLE = "OPDI_BUCKET_QUOTA_GB"

#: Free space below which a day does not start, in GB. A worldwide day adds
#: about 29 GB before ``prune`` removes its working tables (measured on
#: 2026-06-14: the reports of the next day 9.0, the tracks 9.3, the cleaned
#: tracks 9.2, events and measurements 1.3, published files 0.5), so the
#: floor leaves room for one day and a small margin.
DEFAULT_MIN_FREE_GB = 32.0

ORDERS = ("newest_first", "oldest_first")

#: Attempts of a step after the first, when it fails for a passing reason.
DEFAULT_RETRIES = 2
#: Seconds between two attempts: time for the storage to stop throttling and
#: for the executors of the stopped session to leave the namespace quota.
DEFAULT_RETRY_PAUSE_S = 120.0

#: Failures that running the step again does not cure, checked first: the
#: bucket full, a table to be written by an earlier step, the publish lock of
#: another run, columns that do not match.
PERMANENT_FAILURES = (
    "QuotaExceeded",
    "Bucket quota",
    "quota has been exceeded",
    "EmptyTableError",
    "holds no data file",
    "PublishLockedError",
    "UNRESOLVED_COLUMN",
    "DATATYPE_MISMATCH",
    "CANNOT_MERGE_SCHEMAS",
    "PATH_NOT_FOUND",
    "Status Code: 403",
    # Memory too small for a task: the same task fails the same way again.
    "UNABLE_TO_ACQUIRE_MEMORY",
    "SparkOutOfMemoryError",
    "java.lang.OutOfMemoryError: Java heap space",
)
#: Failures that pass: the storage throttling or timing out, an upload it
#: lost, executors lost (killed for memory, deleted, evicted) with the data
#: they held, a session that stopped under the step.
TRANSIENT_FAILURES = (
    "503",
    "SlowDown",
    "reduce your request rate",
    "NoSuchUpload",
    "Throttl",
    "timed out",
    "Timeout",
    "Connection reset",
    "Connection refused",
    "Unable to execute HTTP request",
    "ExecutorLostFailure",
    "exit code 137",
    "Lost executor",
    "FetchFailed",
    "Missing an output location",
    "has failed the maximum allowable number of times",
    "Checkpoint block",
    "SparkContext was shut down",
    "SparkContext has been shutdown",
    "Py4JNetworkError",
    "exceeded quota: ",  # Kubernetes refusing an executor pod for a while
)
#: Python errors of the code or the configuration: the same input gives them again.
PERMANENT_TYPES = (
    ValueError,
    TypeError,
    KeyError,
    AttributeError,
    NameError,
    ImportError,
    AssertionError,
    NotImplementedError,
)


def classify_failure(exc: BaseException) -> str:
    """``"transient"`` when running the step again may succeed, else ``"permanent"``.

    Decided from the text of the error and of its causes (a Spark error
    carries the Java error in its text). Known permanent causes are checked
    first, then known passing ones; a Python error of the code itself
    (:data:`PERMANENT_TYPES`) is permanent; any other error of Spark or of
    the storage is taken as passing, since running a step again is safe and
    the attempts are few.
    """
    texts = []
    seen = exc
    while seen is not None and len(texts) < 10:
        texts.append(f"{type(seen).__name__}: {seen}")
        seen = seen.__cause__ or seen.__context__
    text = "\n".join(texts)
    if any(p.lower() in text.lower() for p in PERMANENT_FAILURES):
        return "permanent"
    if any(p in text for p in TRANSIENT_FAILURES):
        return "transient"
    if isinstance(exc, PERMANENT_TYPES):
        return "permanent"
    return "transient"


#: The step that writes the day folders of each working table. When a step
#: of a day finds a folder it reads missing, the day is built again from the
#: step that writes it.
PRODUCERS: dict[str, str] = {
    "osn_statevectors_v2": "01",
    "osn_tracks": "02",
    "osn_tracks_clean": "02a",
    "opdi_flight_list": "03",
    "opdi_flight_events": "04",
    "opdi_measurements": "04",
}


def _tracks_read_by(step: str, config) -> str:
    """The track table step 03 or 04 reads under ``config``.

    The same rule as the steps themselves: the cleaned tracks when cleaning
    is on and the step is set to read them, else the tracks of step 02.
    """
    cleaning = config.cleaning
    if step == "03":
        clean = cleaning.enabled and cleaning.feeds_flight_list
    else:
        clean = cleaning.enabled and config.events.feeds_from_clean_tracks
    return "osn_tracks_clean" if clean else "osn_tracks"


def step_inputs(step: str, day: date, config) -> list[tuple[str, str, str]]:
    """The day folders that ``step`` reads for ``day``.

    Each is given as (table, partition column, value), for example
    ``("osn_tracks", "dof", "2026-06-14")``. Step 01 reads the OpenSky
    archive, not the warehouse, so it has none.

    * 02 reads the position reports of D-1, D and D+1.
    * 02a reads the tracks of D (none when cleaning is off).
    * 03 and 04 read the cleaned tracks of D, or the tracks of step 02 when
      the configuration says so.
    * 04b reads the flight list and the events of D.
    * 09 reads the flight list, the events and the measurements of D.
    """
    d = day.isoformat()
    if step == "01":
        return []
    if step == "02":
        return [
            ("osn_statevectors_v2", "event_time_day", (day + timedelta(days=k)).isoformat())
            for k in (-1, 0, 1)
        ]
    if step == "02a":
        return [("osn_tracks", "dof", d)] if config.cleaning.enabled else []
    if step in ("03", "04"):
        return [(_tracks_read_by(step, config), "dof", d)]
    if step == "04b":
        return [("opdi_flight_list", "DOF", d), ("opdi_flight_events", "dof", d)]
    if step == "09":
        return [
            ("opdi_flight_list", "DOF", d),
            ("opdi_flight_events", "dof", d),
            ("opdi_measurements", "dof", d),
        ]
    raise ValueError(f"unknown step {step!r}")


def _present(storage, cache: dict, table: str, column: str) -> set:
    if (table, column) not in cache:
        try:
            cache[(table, column)] = set(storage.list_partitions(table, column))
        except Exception:  # noqa: BLE001 - a missing table has no folders
            cache[(table, column)] = set()
    return cache[(table, column)]


def missing_inputs(storage, step: str, day: date, cache: dict | None = None) -> list[tuple]:
    """The day folders ``step`` reads for ``day`` that are not in the warehouse.

    Args:
        storage: A :class:`~opdi.utils.storage.StorageManager`.
        step: One of :data:`DAY_STEPS`.
        day: The day.
        cache: Folder listings already made, reused and filled in.
    """
    cache = {} if cache is None else cache
    return [
        (table, column, value)
        for table, column, value in step_inputs(step, day, storage.config)
        if value not in _present(storage, cache, table, column)
    ]


def _describe(folders) -> str:
    return ", ".join(f"{table} {column}={value}" for table, column, value in folders)


def restart_step(storage, day: date, first: str) -> tuple[str, list[tuple]]:
    """The step from which ``day`` must run when its next step is ``first``.

    Steps before ``first`` are recorded as finished and will not run. When a
    folder that ``first`` or a later step reads is missing and is written by
    one of those earlier steps, the day must start again from that earlier
    step; the check is repeated from there, so a chain of missing folders
    leads back to the step whose inputs are all present (at the latest step
    01, which reads the OpenSky archive).

    Returns:
        The step to start from and the missing folders found.
    """
    cache: dict = {}
    start = DAY_STEPS.index(first)
    found: list[tuple] = []
    while True:
        earlier = []
        for step in DAY_STEPS[start:]:
            for folder in missing_inputs(storage, step, day, cache):
                producer = DAY_STEPS.index(PRODUCERS[folder[0]])
                if producer < start:
                    earlier.append(producer)
                    if folder not in found:
                        found.append(folder)
        if not earlier:
            return DAY_STEPS[start], found
        start = min(earlier)


def days_in_progress(storage) -> set[date]:
    """The days that have started but are not published.

    A day has started when at least one of its steps is recorded as
    finished, and is published when its step 09 is. The folders such a day
    reads are never removed, whatever order the days run in.
    """
    started: set[date] = set()
    published: set[date] = set()
    for key in storage.done_keys():
        step, _, value = key.partition("@")
        try:
            day = date.fromisoformat(value)
        except ValueError:
            continue
        started.add(day)
        if step == "09":
            published.add(day)
    return started - published


def needed_folders(days: Sequence[date] | set[date], config=None) -> dict[str, set[str]]:
    """Table -> the day values of the internal tables that ``days`` read.

    The position reports of D-1 to D+1 and the tracks of D, for every day D.
    """
    needed: dict[str, set[str]] = {table: set() for table in INTERNAL_TABLES}
    for day in days:
        for k in (-1, 0, 1):
            needed["osn_statevectors_v2"].add((day + timedelta(days=k)).isoformat())
        needed["osn_tracks"].add(day.isoformat())
        needed["osn_tracks_clean"].add(day.isoformat())
    return needed


# --- planning ---------------------------------------------------------------


def days(start: date, end: date, order: str = "newest_first") -> list[date]:
    """Every day from ``start`` to ``end``, both included.

    Args:
        start: First day.
        end: Last day.
        order: ``"newest_first"`` (the default) or ``"oldest_first"``.

    Raises:
        ValueError: If ``end`` is before ``start`` or the order is unknown.
    """
    if order not in ORDERS:
        raise ValueError(f"order must be one of {ORDERS}, not {order!r}")
    if end < start:
        raise ValueError(f"end ({end}) is before start ({start})")
    result = [start + timedelta(days=n) for n in range((end - start).days + 1)]
    return result[::-1] if order == "newest_first" else result


# --- configuration and sessions ----------------------------------------------


#: Environment variable that adds ADS-C as a second source of positions
#: (``AdscConfig.enabled``). The option ``--adsc`` sets it, so every step of
#: the command, each in its own session, sees the same choice.
ADSC_VARIABLE = "OPDI_ADSC"


def make_config(warehouse: str | None = None, worldwide: bool = True):
    """The ``opensky`` configuration for ``warehouse`` and the coverage.

    ADS-C is merged into the tracks when the environment variable
    ``OPDI_ADSC`` is ``1``; see :class:`opdi.config.AdscConfig`.
    """
    from opdi.config import OPDIConfig

    config = OPDIConfig.for_environment("opensky", worldwide=worldwide, warehouse=warehouse)
    if os.environ.get(ADSC_VARIABLE, "").strip().lower() in ("1", "true", "yes"):
        config.adsc.enabled = True
    return config


def steps_run_with(step: str, config) -> tuple[str, ...]:
    """The pipeline steps one unit runs: step 01 also fetches ADS-C when it is on."""
    if step == "01" and config.adsc.enabled:
        return ("01", "01b")
    return (step,)


def forget_dead_java_process() -> bool:
    """Drop PySpark's link to its Java process when that process has ended.

    PySpark keeps one Java process for the life of the Python process and
    connects every new session to it. When it has died (killed for memory, for
    example), the next session fails at once with "Connection refused", so a
    second attempt in the same command could never work. With the link
    dropped, the next session starts a new Java process.

    Returns:
        True when a dead process was forgotten.
    """
    from pyspark import SparkContext
    from pyspark.sql import SparkSession

    gateway = getattr(SparkContext, "_gateway", None)
    process = getattr(gateway, "proc", None)
    if process is None or process.poll() is None:
        return False
    SparkContext._gateway = None
    SparkContext._jvm = None
    SparkContext._active_spark_context = None
    SparkSession._instantiatedSession = None
    SparkSession._activeSession = None
    return True


def _session(config, name: str, distributed: bool | None = None):
    """A Spark session for one unit, with a driver heap that fits the machine."""
    from opdi import periodrun
    from opdi.utils.spark_helpers import SparkSessionManager

    if forget_dead_java_process():
        print("  the Java process of the last session has ended; starting a new one")

    mem = periodrun._cgroup_v2_limit()
    limit_bytes, used_bytes = mem if mem else (None, 0)
    config.spark.driver_memory = periodrun.safe_driver_memory(
        config.spark.driver_memory, limit_bytes, used_bytes
    )
    if distributed is None:
        distributed = bool(config.spark.k8s_master)
    return SparkSessionManager.create_session(
        app_name=name,
        config=config,
        distributed=distributed,
        extra_configs=periodrun._session_extras(),
    )


def _step_kwargs() -> dict:
    from opdi import periodrun

    return dict(
        airports_hex_path="data/airport_hex/zones_res7_processed.parquet",
        airports_hex_raw_path="data/airport_hex/zones_res7.parquet",
        run_reference={k: True for k in periodrun.REFERENCE_OUTPUTS},
        adep_mode=None,
        ades_mode=None,
    )


# --- one unit -----------------------------------------------------------------


def unit_key(step: str, day: date | None) -> str:
    """Name under which a finished unit is recorded, for example ``02@2026-06-14``."""
    from opdi.periodrun import day_state_key

    return step if day is None else day_state_key(step, day)


def _check_unit(step: str, day: date | None) -> None:
    if step == REFERENCE_STEP:
        if day is not None:
            raise ValueError("step 00 builds the reference tables and takes no day")
        return
    if step not in DAY_STEPS:
        raise ValueError(
            f"unknown step {step!r}; expected {REFERENCE_STEP} or one of {', '.join(DAY_STEPS)}"
        )
    if day is None:
        raise ValueError(f"step {step} needs a day")


def run_unit(
    step: str,
    day: date | None,
    warehouse: str | None = None,
    worldwide: bool = True,
    force: bool = False,
    allow_empty: bool = False,
    retries: int = DEFAULT_RETRIES,
    retry_pause: float = DEFAULT_RETRY_PAUSE_S,
) -> int:
    """Run one step for one day, or step 00 when ``day`` is None.

    The unit is skipped when the warehouse records it as finished, unless
    ``force`` is set. It is recorded as finished only when it succeeds.

    A step that fails for a passing reason (:func:`classify_failure`: the
    storage throttling, executors lost) is run again, up to ``retries``
    times, each time in a new Spark session after ``retry_pause`` seconds.
    Running a step again is safe: each step replaces the day's folders as a
    whole, and its mark is written only at the end. A permanent failure
    stops at once.

    Args:
        step: ``"00"`` or one of :data:`DAY_STEPS`.
        day: The day, or None for step 00.
        warehouse: The warehouse; see :meth:`opdi.config.OPDIConfig.for_environment`.
        worldwide: Process the whole world (the default) or only the European box.
        force: Run the unit even when it is recorded as finished.
        allow_empty: For step 09, replace published files that have rows
            with empty ones (see :func:`opdi.output.published.publish_day`).
        retries: Attempts after the first, for a passing failure.
        retry_pause: Seconds between two attempts.

    Returns:
        0 when the unit succeeded or was already finished, 1 when it failed.

    Raises:
        ValueError: If the step is unknown, or the day is missing or not
            expected.
    """
    _check_unit(step, day)
    label = f"step {step}" + (f" day {day}" if day is not None else "")
    attempts = max(0, int(retries)) + 1
    for attempt in range(1, attempts + 1):
        started = time.time()
        try:
            return _attempt_unit(step, day, warehouse, worldwide, force, allow_empty)
        except Exception as exc:  # noqa: BLE001 - reported as an exit code
            kind = classify_failure(exc)
            print(
                f"  {label} failed after {time.time() - started:.0f} s "
                f"(attempt {attempt} of {attempts}, {kind}): {exc}"
            )
            traceback.print_exc()
            if kind == "permanent":
                print(f"  {label}: not retried; the cause has to be removed first.")
                return 1
            if attempt == attempts:
                print(f"  {label}: still failing after {attempts} attempts; stopped.")
                return 1
            print(f"  {label}: running it again in {retry_pause:.0f} s")
            time.sleep(retry_pause)
    return 1


def _attempt_unit(
    step: str,
    day: date | None,
    warehouse: str | None,
    worldwide: bool,
    force: bool,
    allow_empty: bool,
) -> int:
    """One attempt of :func:`run_unit`, in its own Spark session. Raises on failure."""
    from opdi import periodrun
    from opdi.utils.storage import StorageManager

    config = make_config(warehouse, worldwide)
    label = f"step {step}" + (f" day {day}" if day is not None else "")
    print(f"OPDI {label}")
    print(config.describe_target())

    config.spark.size_executors_for_step(step)
    spark = _session(config, f"OPDI {label}")
    started = time.time()
    try:
        storage = StorageManager(spark, config)
        problem = storage.check_coverage()
        if problem is not None:
            print(f"Refused: {problem}")
            return 1
        key = unit_key(step, day)
        # Steps 00 and 01 are never skipped on their own mark: step 00 checks
        # which reference tables are missing or empty and builds only those,
        # and step 01 lists the report folders of its three days and fetches
        # only the missing ones (it is skipped when the whole day is built).
        if not force and step not in (REFERENCE_STEP, "01") and storage.is_done(key):
            print(f"  {label} is already finished; skipped (pass --force to run it again)")
            return 0
        # Step 01 of a day whose later steps are all finished has nothing left to
        # feed: the day is built, and its reports may have been pruned, so fetching
        # them again would only download the archive for nothing.
        if (
            not force
            and step == "01"
            and all(storage.is_done(unit_key(s, day)) for s in DAY_STEPS if s != "01")
        ):
            print(
                f"  {label}: every later step of the day is already finished; skipped "
                "(pass --force to run it again)"
            )
            return 0
        if day is not None:
            gone = missing_inputs(storage, step, day)
            if gone:
                print(
                    f"Not started: {label} reads {_describe(gone)}, which is not in the "
                    "warehouse (removed, or never written). Build the day again from "
                    f"step 01 with: python -m opdi.orchestration day --day {day} --force"
                )
                return 1

        kwargs = _step_kwargs()
        if step == REFERENCE_STEP:
            from opdi.runner import STEPS, reference_substeps_for_coverage

            todo = periodrun.reference_substeps_to_run(storage, force=force)
            for substep, run in reference_substeps_for_coverage(config).items():
                if not run:
                    todo[substep] = False
            if not any(todo.values()):
                print("  every reference table is already built; nothing to do")
            else:
                if todo.get("00b"):
                    problems = periodrun.preflight_fresh_build(config)
                    if problems:
                        print("Not started: " + "; ".join(problems))
                        return 1
                kwargs["run_reference"] = todo
                STEPS[REFERENCE_STEP](spark, config, **kwargs)
        else:
            missing = periodrun.preflight(storage) if step in STEPS_NEEDING_REFERENCE else []
            if missing:
                print(
                    "Missing or unreadable reference tables: "
                    + ", ".join(missing)
                    + ". Run 'python -m opdi.orchestration reference' first."
                )
                return 1
            kwargs["allow_empty"] = allow_empty
            for part in steps_run_with(step, config):
                periodrun.run_day_step(spark, config, part, day, kwargs)

        elapsed = time.time() - started
        storage.mark_done(key, elapsed)
        print(f"  {label} finished in {elapsed:.0f} s")
        return 0
    finally:
        try:
            spark.stop()
        except Exception as exc:  # noqa: BLE001 - a session that is already gone
            print(f"  stopping the Spark session: {exc}")


def unfinished_steps(day: date, warehouse: str | None = None, worldwide: bool = True) -> list[str]:
    """The steps of ``day`` not yet recorded as finished in the warehouse.

    Uses a small local Spark session, so that checking a finished day costs
    seconds rather than a session on the cluster.
    """
    from opdi.utils.storage import StorageManager

    config = make_config(warehouse, worldwide)
    spark = _session(config, f"OPDI check {day}", distributed=False)
    try:
        storage = StorageManager(spark, config)
        return [s for s in DAY_STEPS if not storage.is_done(unit_key(s, day))]
    finally:
        spark.stop()


def _resume_plan(day: date, first: str, warehouse: str | None, worldwide: bool) -> list[str]:
    """The steps to run for ``day``, whose first unfinished step is ``first``.

    When a folder that a remaining step reads is gone (removed by pruning,
    for example, while the day waited to be run again), the marks of the day
    are cleared from the step that writes that folder onwards, and the day
    starts again from step 01. Step 01 then lists its folders and fetches
    only the missing days, and the steps whose outputs are still there keep
    their marks and are skipped.
    """
    from opdi.utils.storage import StorageManager

    config = make_config(warehouse, worldwide)
    spark = _session(config, f"OPDI check {day}", distributed=False)
    try:
        storage = StorageManager(spark, config)
        start, gone = restart_step(storage, day, first)
        if start == first:
            return list(DAY_STEPS[DAY_STEPS.index(first) :])
        print(
            f"  day {day}: {_describe(gone)} is no longer in the warehouse; "
            f"the day runs again from step 01 (marks cleared from step {start})"
        )
        for step in DAY_STEPS[DAY_STEPS.index(start) :]:
            storage.clear_done(unit_key(step, day))
        return list(DAY_STEPS)
    finally:
        spark.stop()


def run_day(
    day: date,
    warehouse: str | None = None,
    worldwide: bool = True,
    force: bool = False,
    keep_internal: bool = False,
    min_free_gb: float = DEFAULT_MIN_FREE_GB,
    keep_days: int = DEFAULT_KEEP_DAYS,
    drop_published_working: bool = False,
    working_keep_days: int = DEFAULT_WORKING_KEEP_DAYS,
    allow_empty: bool = False,
    retries: int = DEFAULT_RETRIES,
    retry_pause: float = DEFAULT_RETRY_PAUSE_S,
) -> int:
    """Run every step of ``day`` in order, publishing last.

    Each step is retried after a passing failure (``retries``,
    ``retry_pause``; see :func:`run_unit`).

    Checks the free space first, then runs :data:`DAY_STEPS`. Finished steps
    are skipped, so running a failed day again continues where it stopped.
    After publishing, the day folders of the internal tables outside a window
    of ``keep_days`` days around ``day`` are removed (see :func:`prune_plan`),
    unless ``keep_internal`` is set. With ``drop_published_working``, the
    working events and measurements of published days are pruned as well;
    see :func:`prune_internal`.

    Returns:
        0 when every step succeeded, 1 at the first failure.
    """
    if force:
        todo = list(DAY_STEPS)
    else:
        todo = unfinished_steps(day, warehouse, worldwide)
        if not todo:
            print(f"  day {day} is already finished; skipped (pass --force to run it again)")
            return 0
        todo = _resume_plan(day, todo[0], warehouse, worldwide)
    if min_free_gb > 0:
        try:
            check_space(min_free_gb, warehouse=warehouse, worldwide=worldwide)
        except RuntimeError as exc:
            print(f"Not started: {exc}")
            return 1
    for step in todo:
        rc = run_unit(
            step,
            day,
            warehouse=warehouse,
            worldwide=worldwide,
            force=force,
            allow_empty=allow_empty,
            retries=retries,
            retry_pause=retry_pause,
        )
        if rc != 0:
            return rc
    if not keep_internal:
        prune_internal(
            day,
            keep_days,
            warehouse=warehouse,
            worldwide=worldwide,
            drop_published_working=drop_published_working,
            working_keep_days=working_keep_days,
        )
    return 0


# --- free space -----------------------------------------------------------------


def _bucket_root(path: str) -> str:
    scheme, rest = path.split("://", 1)
    return f"{scheme}://{rest.split('/', 1)[0]}"


def free_space_gb(
    warehouse: str | None = None,
    quota_gb: float | None = None,
    worldwide: bool = True,
) -> float:
    """Free space where the warehouse is, in GB (10^9 bytes).

    For a local folder it is the free space of its disk. For S3 it is the
    bucket quota minus the bytes stored in the whole bucket; counting them
    lists every file of the bucket, which takes a few seconds to minutes.

    Args:
        warehouse: The warehouse; see :func:`make_config`.
        quota_gb: Bucket quota in GB. When omitted, ``OPDI_BUCKET_QUOTA_GB``,
            else :data:`DEFAULT_QUOTA_GB`.
        worldwide: Coverage, used only to build the configuration.
    """
    config = make_config(warehouse, worldwide)
    root = config.project.release_root
    if root.startswith("file://") or "://" not in root:
        path = os.path.abspath(root[len("file://") :] if root.startswith("file://") else root)
        while not os.path.exists(path):
            path = os.path.dirname(path)
        return shutil.disk_usage(path).free / 1e9

    if quota_gb is None:
        quota_gb = float(os.environ.get(QUOTA_VARIABLE, DEFAULT_QUOTA_GB))
    spark = _session(config, "OPDI free space", distributed=False)
    try:
        jvm = spark._jvm
        p = jvm.org.apache.hadoop.fs.Path(_bucket_root(root) + "/")
        fs = p.getFileSystem(spark._jsc.hadoopConfiguration())
        used = int(fs.getContentSummary(p).getLength())
    finally:
        spark.stop()
    return quota_gb - used / 1e9


def check_space(
    min_free_gb: float,
    warehouse: str | None = None,
    quota_gb: float | None = None,
    worldwide: bool = True,
) -> None:
    """Fail when less than ``min_free_gb`` GB are free where the warehouse is.

    Raises:
        RuntimeError: If the free space is below ``min_free_gb``.
    """
    free = free_space_gb(warehouse, quota_gb, worldwide)
    print(f"  free space  : {free:.1f} GB (at least {min_free_gb:.1f} GB needed)")
    if free < min_free_gb:
        raise RuntimeError(
            f"only {free:.1f} GB free where the warehouse is, below the {min_free_gb:.1f} GB "
            "needed to process a day. Free space in the bucket, or lower the limit."
        )


# --- removing internal tables -------------------------------------------------


def prune_plan(
    day: date,
    keep_days: int,
    present: dict[str, Sequence[str]],
    in_progress: Sequence[date] | set[date] = (),
) -> dict[str, list[str]]:
    """Which day folders of the internal tables :func:`prune_internal` removes.

    The folders from ``keep_days - 1`` days before ``day`` to ``keep_days``
    days after it are kept; the others are removed. The window reaches both
    ways because a backfill can process the days newest first. The folders
    that a day in ``in_progress`` reads (see :func:`needed_folders`) are
    always kept, so a day that failed can be run again.

    Args:
        day: The day just published.
        keep_days: Size of the window kept; see :data:`DEFAULT_KEEP_DAYS`.
        present: Table name -> the day values of its folders.
        in_progress: Days that have started and are not published (see
            :func:`days_in_progress`).

    Returns:
        Table name -> the day values to remove, only for tables in
        :data:`INTERNAL_TABLES`.
    """
    if keep_days < 1:
        raise ValueError("keep_days must be at least 1: the next day needs the last one")
    oldest_kept = day - timedelta(days=keep_days - 1)
    newest_kept = day + timedelta(days=keep_days)
    needed = needed_folders(in_progress)
    plan: dict[str, list[str]] = {}
    for table, values in present.items():
        if table not in INTERNAL_TABLES:
            continue
        old = []
        for value in values:
            if str(value)[:10] in needed[table]:
                continue
            try:
                if not oldest_kept <= date.fromisoformat(str(value)[:10]) <= newest_kept:
                    old.append(value)
            except ValueError:
                continue
        if old:
            plan[table] = sorted(old)
    return plan


def working_prune_plan(
    day: date,
    keep_days: int,
    present: dict[str, Sequence[str]],
    published: set[date],
) -> dict[str, list[str]]:
    """Which day folders of the working events and measurements may be removed.

    Publishing day E reads the working events and measurements of E-1, E and
    E+1 (an event is stored under the day of its track, which can differ by
    one day from the day of its flight). The folder of day E is therefore
    removed only when E-1, E and E+1 are all published (both files and a
    catalogue row exist, see :func:`published_days`), and when E lies more
    than ``keep_days`` days before or after ``day``. The first and the last
    day of a run of published days keep their folders until the day beyond
    them is published too; that costs at most two days of working tables.

    Args:
        day: The day just published.
        keep_days: Days kept on each side of ``day``; 0 keeps only ``day``.
        present: Table name -> the day values of its folders.
        published: The days that are published.

    Returns:
        Table name -> the day values to remove, only for tables in
        :data:`WORKING_TABLES`.
    """
    if keep_days < 0:
        raise ValueError("keep_days must be 0 or more")
    oldest_kept = day - timedelta(days=keep_days)
    newest_kept = day + timedelta(days=keep_days)
    plan: dict[str, list[str]] = {}
    for table, values in present.items():
        if table not in WORKING_TABLES:
            continue
        old = []
        for value in values:
            try:
                value_day = date.fromisoformat(str(value)[:10])
            except ValueError:
                continue
            one = timedelta(days=1)
            neighbours = {value_day - one, value_day, value_day + one}
            if neighbours <= published and not oldest_kept <= value_day <= newest_kept:
                old.append(value)
        if old:
            plan[table] = sorted(old)
    return plan


def published_days(storage) -> set[date]:
    """The days whose two published files and catalogue row all exist.

    Args:
        storage: A :class:`~opdi.utils.storage.StorageManager` (only its
            ``spark`` session and ``base_path`` are used).
    """
    from opdi.output.published import PublishedLayout, _exists

    spark = storage.spark
    layout = PublishedLayout.for_storage(storage)
    if not _exists(spark, layout.catalogue):
        return set()
    catalogued = {r["day"] for r in spark.read.parquet(layout.catalogue).select("day").collect()}
    return {
        d
        for d in catalogued
        if _exists(spark, layout.flight_list(d)) and _exists(spark, layout.flight_events(d))
    }


def prune_internal(
    day: date,
    keep_days: int = DEFAULT_KEEP_DAYS,
    warehouse: str | None = None,
    worldwide: bool = True,
    storage=None,
    drop_published_working: bool = False,
    working_keep_days: int = DEFAULT_WORKING_KEEP_DAYS,
) -> int:
    """Remove the day folders of the internal tables that are no longer needed.

    The tables in :data:`INTERNAL_TABLES` are pruned to a window around
    ``day``. With ``drop_published_working``, the working events and
    measurements (:data:`WORKING_TABLES`) of published days outside a wider
    window are removed too (see :func:`working_prune_plan`). The working
    flight list, the reference tables and everything under ``published/``
    are always kept.

    Args:
        day: The day just published.
        keep_days: Size of the window kept; see :func:`prune_plan`.
        warehouse: The warehouse; see :func:`make_config`.
        worldwide: Coverage, used only to build the configuration.
        storage: A :class:`~opdi.utils.storage.StorageManager` to use instead
            of opening a session.
        drop_published_working: Also remove the working events and
            measurements of days that are already published.
        working_keep_days: Days of working events and measurements kept on
            each side of ``day`` when ``drop_published_working`` is set.

    Returns:
        The number of day folders removed.

    Raises:
        RuntimeError: If a table to prune resolves to a path inside a
            ``published`` folder.
    """
    spark = None
    if storage is None:
        from opdi.utils.storage import StorageManager

        config = make_config(warehouse, worldwide)
        spark = _session(config, f"OPDI prune {day}", distributed=False)
        storage = StorageManager(spark, config)
    try:
        tables = dict(INTERNAL_TABLES)
        if drop_published_working:
            tables.update(WORKING_TABLES)
        for table in tables:
            path = f"{storage.base_path.rstrip('/')}/{table}"
            if "/published/" in path + "/":
                raise RuntimeError(f"refusing to prune {path}: it is inside a published folder")
        present = {}
        for table, column in INTERNAL_TABLES.items():
            try:
                present[table] = storage.list_partitions(table, column)
            except Exception:  # noqa: BLE001 - a missing table has nothing to prune
                present[table] = []
        plan = prune_plan(day, keep_days, present, days_in_progress(storage))
        if drop_published_working:
            working = {}
            for table, column in WORKING_TABLES.items():
                try:
                    working[table] = storage.list_partitions(table, column)
                except Exception:  # noqa: BLE001 - a missing table has nothing to prune
                    working[table] = []
            plan.update(
                working_prune_plan(day, working_keep_days, working, published_days(storage))
            )
        removed = 0
        for table, values in plan.items():
            n = storage.drop_partitions(table, tables[table], values)
            print(f"  removed {n} day folder(s) of {table}: {', '.join(values)}")
            removed += n
        return removed
    finally:
        if spark is not None:
            spark.stop()


# --- the publish lock -------------------------------------------------------------


def clear_publish_lock(warehouse: str | None = None, worldwide: bool = True) -> bool:
    """Remove the publish lock that a stopped publish left behind.

    Check first that no OPDI command still runs against the warehouse.
    Returns whether there was a lock.
    """
    from opdi.output.published import PublishedLayout, clear_lock
    from opdi.utils.storage import StorageManager

    config = make_config(warehouse, worldwide)
    spark = _session(config, "OPDI clear lock", distributed=False)
    try:
        layout = PublishedLayout.for_storage(StorageManager(spark, config))
        removed = clear_lock(spark, layout)
        print(f"  publish lock {'removed' if removed else 'not found'} in {layout.state}")
        return removed
    finally:
        spark.stop()


# --- moving the published files into the partition folders ------------------------


def migrate_hive(
    warehouse: str | None = None, worldwide: bool = True, dry_run: bool = False
) -> dict:
    """Move the published files of the flat layout into the ``year=/dof=`` folders.

    See :func:`opdi.output.published.migrate_to_hive`. Run it once per
    warehouse, with no publish running; running it again is safe.
    """
    from opdi.output.published import PublishedLayout, migrate_to_hive
    from opdi.utils.storage import StorageManager

    config = make_config(warehouse, worldwide)
    spark = _session(config, "OPDI migrate to partition folders", distributed=False)
    try:
        layout = PublishedLayout.for_storage(StorageManager(spark, config))
        print(f"  {'dry run: ' if dry_run else ''}moving the published files in {layout.root}")
        result = migrate_to_hive(spark, layout, dry_run=dry_run)
        print(
            f"  {result['moved']} file(s) {'to move' if dry_run else 'moved'}, "
            f"{result['skipped']} already in place, indexes rebuilt: "
            f"{', '.join(result['months']) or 'none'}"
        )
        for path in result["left"]:
            print(f"  still in the flat layout: {path}")
        return result
    finally:
        spark.stop()


# --- the public copy of the last months --------------------------------------------

#: Bucket and folder of the public copy; the release is added (``.../v2.0.0``).
PUBLIC_TARGET = "eurocontrol-public/opdi"


def _no_scheme(path: str) -> str:
    """``path`` without ``s3a://``, ``s3://`` or ``file://``, as pyarrow names it."""
    return path.split("://", 1)[1] if "://" in path else path


def _public_filesystem(config):
    """The S3 file system of the warehouse, with the keys of the environment."""
    from opdi.output.public import s3_filesystem

    return s3_filesystem(config.spark.s3_endpoint)


def publish_public(
    warehouse: str | None = None,
    worldwide: bool = True,
    day: date | None = None,
    months: int = 6,
    dry_run: bool = False,
    target: str | None = None,
) -> dict:
    """Bring the public copy of the last ``months`` months up to date.

    See :func:`opdi.output.public.copy_to_public`. The published folder of
    the warehouse is only read. Starts no Spark session.

    Args:
        warehouse: The warehouse whose published files are copied.
        worldwide: Coverage of the warehouse.
        day: Day of the run, the end of the window; default today (UTC).
        months: Months kept in the public copy.
        dry_run: Only report what would change.
        target: Folder of the public copy, without scheme; default
            ``eurocontrol-public/opdi/<release>``.
    """
    from opdi.output.public import copy_to_public
    from opdi.output.schema import RELEASE

    config = make_config(warehouse, worldwide)
    source = f"{_no_scheme(config.project.release_root).rstrip('/')}/published"
    target = _no_scheme(target) if target else f"{PUBLIC_TARGET}/{RELEASE}"
    day = day or datetime.now(timezone.utc).date()
    print(f"  public copy{' (dry run)' if dry_run else ''}: {source} -> {target}, day {day}")
    return copy_to_public(
        _public_filesystem(config), source, target, day, months=months, dry_run=dry_run
    )


# --- command line --------------------------------------------------------------


def _day(value: str) -> date:
    try:
        return date.fromisoformat(value)
    except ValueError:
        raise argparse.ArgumentTypeError(f"expected a date as YYYY-MM-DD, got {value!r}") from None


def _working_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--drop-published-working",
        action="store_true",
        help="Also remove the working events and measurements of days that are "
        "already published (both files and a catalogue row). The working flight "
        "list is always kept.",
    )
    parser.add_argument(
        "--working-keep-days",
        type=int,
        default=DEFAULT_WORKING_KEEP_DAYS,
        help="Days of working events and measurements kept on each side of the day "
        f"(default {DEFAULT_WORKING_KEEP_DAYS}).",
    )


def _allow_empty_argument(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--allow-empty",
        action="store_true",
        help="Step 09: replace published files that have rows with empty ones. "
        "Without it, publishing an empty day over a published one is refused.",
    )


def _parser() -> argparse.ArgumentParser:
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument(
        "--warehouse",
        default=None,
        help="Warehouse to use (default: OPDI_WAREHOUSE if set, else " "s3a://eurocontrol/opdi).",
    )
    common.add_argument(
        "--adsc",
        action="store_true",
        default=False,
        help="Merge ADS-C reports into the tracks (a second source of positions, "
        "mainly over oceans). It changes the track identifiers of aircraft that "
        "have ADS-C reports, so use one warehouse with it or without it, not both.",
    )
    common.add_argument(
        "--europe",
        dest="worldwide",
        action="store_false",
        default=True,
        help="Keep only positions inside the European box.",
    )
    common.add_argument(
        "--force",
        action="store_true",
        help="Run units again even when they are recorded as finished.",
    )
    common.add_argument(
        "--retries",
        type=int,
        default=DEFAULT_RETRIES,
        help=f"Attempts of a step after the first, after a passing failure (default "
        f"{DEFAULT_RETRIES}).",
    )
    common.add_argument(
        "--retry-pause",
        type=float,
        default=DEFAULT_RETRY_PAUSE_S,
        help=f"Seconds between two attempts (default {DEFAULT_RETRY_PAUSE_S:.0f}).",
    )

    parser = argparse.ArgumentParser(
        prog="python -m opdi.orchestration",
        description="Run the OPDI pipeline one step and one day at a time.",
    )
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("reference", parents=[common], help="Build the reference tables (step 00).")

    step = sub.add_parser("step", parents=[common], help="Run one step for one day.")
    step.add_argument("--step", required=True, choices=DAY_STEPS)
    step.add_argument("--day", type=_day, required=True)
    _allow_empty_argument(step)

    day = sub.add_parser("day", parents=[common], help="Run every step of one day.")
    day.add_argument("--day", type=_day, required=True)
    day.add_argument(
        "--keep-internal",
        action="store_true",
        help="Keep the internal tables of the day after publishing.",
    )
    day.add_argument(
        "--min-free-gb",
        type=float,
        default=DEFAULT_MIN_FREE_GB,
        help=f"Free space needed to start, in GB (default {DEFAULT_MIN_FREE_GB}). "
        "0 skips the check.",
    )
    day.add_argument("--keep-days", type=int, default=DEFAULT_KEEP_DAYS)
    _working_arguments(day)
    _allow_empty_argument(day)

    space = sub.add_parser("check-space", parents=[common], help="Fail when space is short.")
    space.add_argument("--min-free-gb", type=float, default=DEFAULT_MIN_FREE_GB)
    space.add_argument(
        "--quota-gb",
        type=float,
        default=None,
        help=f"Bucket quota in GB (default: {QUOTA_VARIABLE} if set, else " f"{DEFAULT_QUOTA_GB}).",
    )

    sub.add_parser(
        "clear-lock",
        parents=[common],
        help="Remove the publish lock left by a publish that stopped.",
    )

    migrate = sub.add_parser(
        "migrate-hive",
        parents=[common],
        help="Move the published files into the year=/dof= partition folders (once).",
    )
    migrate.add_argument(
        "--dry-run", action="store_true", help="Only print what would be moved."
    )

    public = sub.add_parser(
        "publish-public",
        parents=[common],
        help="Copy the last months of published files into the public bucket.",
    )
    public.add_argument("--day", type=_day, default=None, help="End of the window (default today).")
    public.add_argument("--months", type=int, default=6, help="Months kept (default 6).")
    public.add_argument("--target", default=None, help="Folder of the public copy.")
    public.add_argument("--dry-run", action="store_true", help="Only print what would change.")

    prune = sub.add_parser("prune", parents=[common], help="Remove old internal day folders.")
    prune.add_argument("--day", type=_day, required=True)
    prune.add_argument("--keep-days", type=int, default=DEFAULT_KEEP_DAYS)
    _working_arguments(prune)

    plan = sub.add_parser("plan", help="Print the days of a range as a JSON list.")
    plan.add_argument("--start", type=_day, required=True)
    plan.add_argument("--end", type=_day, required=True)
    plan.add_argument("--order", choices=ORDERS, default="newest_first")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Run one command; see the module description. Returns the exit code."""
    args = _parser().parse_args(argv)
    # Written line by line, so that a log file shows each message when it is
    # printed. Python otherwise holds output back when it does not go to a
    # terminal, and a long step looks silent until it ends.
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(line_buffering=True)
        except (AttributeError, ValueError):
            pass
    if getattr(args, "adsc", False):
        os.environ[ADSC_VARIABLE] = "1"
    try:
        if args.command == "plan":
            print(json.dumps([d.isoformat() for d in days(args.start, args.end, args.order)]))
            return 0
        retry = {
            "retries": getattr(args, "retries", DEFAULT_RETRIES),
            "retry_pause": getattr(args, "retry_pause", DEFAULT_RETRY_PAUSE_S),
        }
        if args.command == "reference":
            return run_unit(
                REFERENCE_STEP, None, args.warehouse, args.worldwide, args.force, **retry
            )
        if args.command == "step":
            if args.allow_empty:
                retry["allow_empty"] = True
            return run_unit(
                args.step, args.day, args.warehouse, args.worldwide, args.force, **retry
            )
        if args.command == "day":
            return run_day(
                args.day,
                args.warehouse,
                args.worldwide,
                args.force,
                args.keep_internal,
                args.min_free_gb,
                args.keep_days,
                args.drop_published_working,
                args.working_keep_days,
                args.allow_empty,
                **retry,
            )
        if args.command == "check-space":
            check_space(args.min_free_gb, args.warehouse, args.quota_gb, args.worldwide)
            return 0
        if args.command == "clear-lock":
            clear_publish_lock(args.warehouse, args.worldwide)
            return 0
        if args.command == "migrate-hive":
            result = migrate_hive(args.warehouse, args.worldwide, args.dry_run)
            return 1 if result["left"] else 0
        if args.command == "publish-public":
            result = publish_public(
                args.warehouse, args.worldwide, args.day, args.months, args.dry_run, args.target
            )
            return 1 if result["errors"] else 0
        if args.command == "prune":
            prune_internal(
                args.day,
                args.keep_days,
                args.warehouse,
                args.worldwide,
                drop_published_working=args.drop_published_working,
                working_keep_days=args.working_keep_days,
            )
            return 0
    except Exception as exc:  # noqa: BLE001 - every failure is an exit code
        print(f"Failed: {exc}", file=sys.stderr)
        traceback.print_exc()
        return 1
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
