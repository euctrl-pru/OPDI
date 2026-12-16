"""A copy of the last months of the published files, in a public bucket.

OpenSky shows OPDI files in a file browser over a public bucket. Only the
recent months are there, to limit bulk downloads. :func:`copy_to_public`
keeps that bucket a copy of the recent part of the published folder:

* every day of the window (:func:`window`) in the published catalogue gets
  its two files, copied under the same path (``<table>/year=YYYY/dof=YYYY-MM-DD/``);
  a file whose size differs from the published one is copied again (the day
  was published again);
* the days that left the window are removed, from the public copy only;
* ``catalogue.parquet`` and the monthly ``index/flight_index_YYYYMM.parquet``
  are written with the rows of the days that are there, so they never list a
  file that is missing.

The published folder is only read: nothing in it is ever written, moved or
deleted. Things that are missing are skipped and reported, never a failure: a
day whose file is not published is left out (and not listed) until it is; no
catalogue means nothing to do; a month without an index gets none. An
unexpected error (for example access denied) is reported and the other days
are still handled.

Works on any pyarrow file system: S3 in production, where a copy between two
buckets of the same server happens on the server, and local folders in the
tests. Paths have no scheme: ``bucket/folder``.
"""

import datetime as dt
from typing import Callable, Dict, List, Optional

from dateutil.relativedelta import relativedelta
from pyarrow import fs

TABLES = ("flight_list", "flight_events")

#: Months of published days kept in the public copy.
DEFAULT_MONTHS = 6


def window(day: dt.date, months: int = DEFAULT_MONTHS) -> tuple:
    """The first and last day of the public copy for a run on ``day``.

    The window starts ``months`` calendar months before ``day`` (the 31st
    becomes the last day of a shorter month) and ends on ``day``.
    """
    return day - relativedelta(months=months), day


def check_paths(source: str, target: str, buckets: bool = True) -> None:
    """Refuse a target that could change the published folder.

    The target must not be the source, hold it, or lie inside it; with
    ``buckets`` (S3), it must also be in another bucket than the source, so
    that a mistyped target never reaches the published files or the
    pipeline's tables beside them.

    Raises:
        ValueError: If the target is refused.
    """
    src, dst = source.strip("/"), target.strip("/")
    overlap = src == dst or dst.startswith(src + "/") or src.startswith(dst + "/")
    same_bucket = buckets and src.split("/", 1)[0] == dst.split("/", 1)[0]
    if overlap or same_bucket:
        raise ValueError(
            f"refusing to copy {source} into {target}: the public copy must be in another "
            "bucket than the published files, so that nothing of them can be changed."
        )


def _rel(table: str, day: dt.date) -> str:
    return f"{table}/year={day:%Y}/dof={day:%Y-%m-%d}/{table}_{day:%Y%m%d}.parquet"


def _info(filesystem, path: str):
    return filesystem.get_file_info(path)


def _exists(filesystem, path: str) -> bool:
    return _info(filesystem, path).type != fs.FileType.NotFound


def _with_parent(filesystem, path: str, action: Callable[[], None]) -> None:
    """Run ``action``; on a missing parent folder, create it and run it again.

    S3 needs no folders, so they are only made where the file system asks
    for them (a local folder).
    """
    try:
        action()
    except FileNotFoundError:
        filesystem.create_dir(path.rsplit("/", 1)[0], recursive=True)
        action()


def _write_parquet(filesystem, table, path: str) -> None:
    import pyarrow.parquet as pq

    _with_parent(
        filesystem,
        path,
        lambda: pq.write_table(table, path, filesystem=filesystem, compression="zstd"),
    )


def _day_folders(filesystem, root: str, table: str) -> Dict[dt.date, str]:
    """The ``dof=`` folders of ``table`` under ``root``, by day."""
    found = {}
    for year in filesystem.get_file_info(fs.FileSelector(f"{root}/{table}", allow_not_found=True)):
        if year.type != fs.FileType.Directory or not year.base_name.startswith("year="):
            continue
        for folder in filesystem.get_file_info(fs.FileSelector(year.path)):
            name = folder.base_name
            if folder.type == fs.FileType.Directory and name.startswith("dof="):
                try:
                    found[dt.date.fromisoformat(name[len("dof=") :])] = folder.path
                except ValueError:
                    continue
    return found


def copy_to_public(
    filesystem,
    source: str,
    target: str,
    day: dt.date,
    months: int = DEFAULT_MONTHS,
    dry_run: bool = False,
    log: Callable[[str], None] = print,
) -> Dict:
    """Bring the public copy ``target`` up to date with the published folder ``source``.

    Args:
        filesystem: A pyarrow file system that reads ``source`` and writes
            ``target``.
        source: The published folder, for example ``eurocontrol/opdi/v2.0.0/published``.
            Only read.
        target: The public copy, for example ``eurocontrol-public/opdi/v2.0.0``.
        day: The day of the run; the window ends on it (see :func:`window`).
        months: Months kept.
        dry_run: Only report what would change.
        log: Where to print each line.

    Returns:
        ``days`` (the days listed in the public catalogue, sorted), ``copied``,
        ``replaced``, ``present`` and ``removed`` (numbers of files),
        ``skipped`` (paths that were missing) and ``errors`` (one line per
        unexpected error).

    Raises:
        ValueError: If ``target`` could reach ``source`` (see :func:`check_paths`).
    """
    import pyarrow.compute as pc
    import pyarrow.parquet as pq

    check_paths(source, target, buckets=filesystem.type_name == "s3")
    first, last = window(day, months)
    result = {
        "days": [],
        "copied": 0,
        "replaced": 0,
        "present": 0,
        "removed": 0,
        "skipped": [],
        "errors": [],
    }
    catalogue_path = f"{source}/catalogue.parquet"
    if not _exists(filesystem, catalogue_path):
        log(f"  no catalogue at {catalogue_path}: nothing to copy")
        return result
    catalogue = pq.read_table(catalogue_path, filesystem=filesystem)
    wanted = sorted(d for d in set(catalogue.column("day").to_pylist()) if first <= d <= last)
    log(f"  window {first} .. {last}: {len(wanted)} published day(s)")

    # Copy the files of the window.
    listed = []
    for d in wanted:
        complete = True
        for table in TABLES:
            src, dst = f"{source}/{_rel(table, d)}", f"{target}/{_rel(table, d)}"
            try:
                src_info = _info(filesystem, src)
                if src_info.type == fs.FileType.NotFound:
                    result["skipped"].append(src)
                    log(f"  skipped, not published: {src}")
                    complete = False
                    continue
                dst_info = _info(filesystem, dst)
                if dst_info.type != fs.FileType.NotFound and dst_info.size == src_info.size:
                    result["present"] += 1
                    continue
                key = "copied" if dst_info.type == fs.FileType.NotFound else "replaced"
                if not dry_run:
                    _with_parent(filesystem, dst, lambda s=src, t=dst: filesystem.copy_file(s, t))
                result[key] += 1
            except Exception as exc:  # noqa: BLE001 - reported, the other days go on
                _error(result, log, f"{src}: {exc}")
                complete = False
        if complete:
            listed.append(d)
    if not dry_run:
        # A day is listed when both its files are in the public copy, also when an error
        # happened on it (a replace that failed leaves the old copy). When even that cannot
        # be seen, the day keeps the place it had in the public catalogue.
        before = _listed_before(filesystem, target)
        listed = []
        for d in wanted:
            try:
                there = all(
                    _exists(filesystem, f"{target}/{_rel(table, d)}") for table in TABLES
                )
            except Exception as exc:  # noqa: BLE001
                _error(result, log, f"{target} {d}: {exc}")
                there = d in before
            if there:
                listed.append(d)
    result["days"] = listed

    if dry_run:
        log(
            f"  dry run: {result['copied']} to copy, {result['replaced']} to replace, "
            f"{result['present']} already there"
        )
        return result

    # Remove the days that left the window, in the public copy only.
    for table in TABLES:
        for d, folder in sorted(_day_folders(filesystem, target, table).items()):
            if first <= d <= last:
                continue
            try:
                # One file at a time, then the empty folder: the OpenSky MinIO refuses
                # pyarrow's bulk delete of a folder's files (DeleteObjects without
                # Content-MD5), while it deletes single objects.
                files = filesystem.get_file_info(fs.FileSelector(folder, recursive=True))
                for f in files:
                    if f.type == fs.FileType.File:
                        filesystem.delete_file(f.path)
                        result["removed"] += 1
                filesystem.delete_dir(folder)
                log(f"  removed {folder}")
            except Exception as exc:  # noqa: BLE001
                _error(result, log, f"{folder}: {exc}")
        try:
            for year in filesystem.get_file_info(
                fs.FileSelector(f"{target}/{table}", allow_not_found=True)
            ):
                if year.type == fs.FileType.Directory and not filesystem.get_file_info(
                    fs.FileSelector(year.path)
                ):
                    filesystem.delete_dir(year.path)
        except Exception as exc:  # noqa: BLE001
            _error(result, log, f"{target}/{table}: {exc}")

    # The catalogue and indexes of the days that are there.
    days = listed
    try:
        keep = pc.is_in(catalogue.column("day"), value_set=_date_array(days))
        _write_parquet(filesystem, catalogue.filter(keep), f"{target}/catalogue.parquet")
    except Exception as exc:  # noqa: BLE001
        _error(result, log, f"catalogue: {exc}")
    months_present = sorted({d.replace(day=1) for d in days})
    written = set()
    for month in months_present:
        name = f"flight_index_{month:%Y%m}.parquet"
        src = f"{source}/index/{name}"
        try:
            if not _exists(filesystem, src):
                result["skipped"].append(src)
                log(f"  skipped, no index: {src}")
                continue
            _copy_index(filesystem, src, f"{target}/index/{name}", set(days))
            written.add(name)
        except Exception as exc:  # noqa: BLE001
            # The public index of that month is kept as it is.
            _error(result, log, f"{src}: {exc}")
            written.add(name)
    try:
        for info in filesystem.get_file_info(
            fs.FileSelector(f"{target}/index", allow_not_found=True)
        ):
            if info.type == fs.FileType.File and info.base_name not in written:
                filesystem.delete_file(info.path)
                log(f"  removed {info.path}")
    except Exception as exc:  # noqa: BLE001
        _error(result, log, f"{target}/index: {exc}")

    log(
        f"  {len(listed)} day(s) public: {result['copied']} copied, {result['replaced']} "
        f"replaced, {result['present']} already there, {result['removed']} removed, "
        f"{len(result['skipped'])} skipped, {len(result['errors'])} error(s)"
    )
    return result


def _error(result: dict, log: Callable[[str], None], message: str) -> None:
    """Record an unexpected error and print it, so the log says what failed and why."""
    result["errors"].append(message)
    log(f"  failed: {message}")


#: Rows read at a time when an index is filtered. A month's index holds about
#: six million rows, close to 1 GB in memory; the copy runs in a small pod.
INDEX_BATCH_ROWS = 100_000


def _copy_index(filesystem, src: str, dst: str, days: set) -> None:
    """Write the rows of ``src`` whose ``dof`` is one of ``days`` to ``dst``.

    When every day of the index is in ``days`` (each month of the window but
    the first), the file is copied as it is, on the server. Otherwise it is
    filtered in batches of :data:`INDEX_BATCH_ROWS` rows, so the index is never
    read whole into memory.
    """
    import pyarrow.compute as pc
    import pyarrow.parquet as pq

    with filesystem.open_input_file(src) as handle:
        dofs = pq.ParquetFile(handle).read(columns=["dof"]).column("dof")
        present = set(pc.unique(dofs).to_pylist())
    if present <= days:
        _with_parent(filesystem, dst, lambda: filesystem.copy_file(src, dst))
        return
    value_set = _date_array(sorted(days))

    def write() -> None:
        with filesystem.open_input_file(src) as handle:
            parquet = pq.ParquetFile(handle)
            with pq.ParquetWriter(
                dst, parquet.schema_arrow, filesystem=filesystem, compression="zstd"
            ) as writer:
                for batch in parquet.iter_batches(batch_size=INDEX_BATCH_ROWS):
                    kept = batch.filter(pc.is_in(batch.column("dof"), value_set=value_set))
                    if kept.num_rows:
                        writer.write_batch(kept)

    _with_parent(filesystem, dst, write)


def _listed_before(filesystem, target: str) -> set:
    """The days of the public catalogue as it is, or none when it cannot be read."""
    import pyarrow.parquet as pq

    try:
        path = f"{target}/catalogue.parquet"
        if not _exists(filesystem, path):
            return set()
        return set(pq.read_table(path, filesystem=filesystem).column("day").to_pylist())
    except Exception:  # noqa: BLE001 - then no day is kept on its old place
        return set()


def _date_array(days: List[dt.date]):
    import pyarrow as pa

    return pa.array(days, pa.date32())


def s3_filesystem(endpoint: Optional[str] = None):
    """The S3 file system of the OPDI warehouse, with the keys of the environment.

    The keys are read from ``AWS_ACCESS_KEY_ID`` and ``AWS_SECRET_ACCESS_KEY``.
    ``OPDI_S3_ENDPOINT`` replaces ``endpoint`` (inside the cluster, the
    internal address of the storage), and ``OPDI_S3_CA_FILE`` names the
    certificate (PEM) that signs that address's TLS certificate.
    """
    import os

    options = {
        "access_key": os.environ.get("AWS_ACCESS_KEY_ID"),
        "secret_key": os.environ.get("AWS_SECRET_ACCESS_KEY"),
        "endpoint_override": os.environ.get("OPDI_S3_ENDPOINT") or endpoint or None,
    }
    if os.environ.get("OPDI_S3_CA_FILE"):
        options["tls_ca_file_path"] = os.environ["OPDI_S3_CA_FILE"]
    return fs.S3FileSystem(**options)
