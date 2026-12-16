"""Tests for the copy of the last six months of published files into the public bucket."""

import datetime as dt
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyarrow import fs

from opdi.output.public import copy_to_public, window

DAYS = (dt.date(2026, 5, 1), dt.date(2026, 6, 15), dt.date(2026, 11, 20))
RUN = dt.date(2026, 12, 3)
TABLES = ("flight_list", "flight_events")


def _rel(table, day):
    return f"{table}/year={day:%Y}/dof={day:%Y-%m-%d}/{table}_{day:%Y%m%d}.parquet"


def _files(root):
    root = Path(root)
    return sorted(p.relative_to(root).as_posix() for p in root.rglob("*") if p.is_file())


@pytest.fixture()
def roots(tmp_path):
    """A prod published folder with three days, and an empty public folder."""
    source = tmp_path / "prod" / "published"
    for day in DAYS:
        for table in TABLES:
            path = source / _rel(table, day)
            path.parent.mkdir(parents=True)
            pq.write_table(pa.table({"flight_id": [f"{table}-{day}"], "dof": [day]}), path)
    pq.write_table(
        pa.table({"day": list(DAYS), "flights": [1, 1, 1]}), source / "catalogue.parquet"
    )
    (source / "index").mkdir()
    for day in DAYS:
        pq.write_table(
            pa.table(
                {"flight_id": [f"f-{day}"], "dof": [day], "file": [_rel("flight_list", day)]}
            ),
            source / "index" / f"flight_index_{day:%Y%m}.parquet",
        )
    target = tmp_path / "public" / "opdi" / "v2.0.0"
    return str(source), str(target)


def _run(roots, day=RUN, filesystem=None, **kwargs):
    source, target = roots
    return copy_to_public(
        filesystem or fs.LocalFileSystem(), source, target, day, log=lambda *_: None, **kwargs
    )


def test_window_is_six_calendar_months():
    assert window(dt.date(2026, 12, 3)) == (dt.date(2026, 6, 3), dt.date(2026, 12, 3))
    assert window(dt.date(2026, 8, 31))[0] == dt.date(2026, 2, 28)


def test_copies_the_days_of_the_window_in_the_same_layout(roots):
    result = _run(roots)
    source, target = roots
    wanted = [_rel(t, d) for d in DAYS[1:] for t in TABLES]
    assert [f for f in _files(target) if "dof=" in f] == sorted(wanted)
    for rel in wanted:
        assert Path(target, rel).read_bytes() == Path(source, rel).read_bytes()
    assert result["days"] == list(DAYS[1:])
    assert result["copied"] == 4 and result["errors"] == []


def test_catalogue_and_indexes_list_only_the_days_present(roots):
    _run(roots)
    _, target = roots
    catalogue = pq.read_table(Path(target, "catalogue.parquet")).column("day").to_pylist()
    assert catalogue == list(DAYS[1:])
    assert sorted(p.name for p in Path(target, "index").iterdir()) == [
        "flight_index_202606.parquet",
        "flight_index_202611.parquet",
    ]
    june = pq.read_table(Path(target, "index", "flight_index_202606.parquet")).to_pylist()
    assert [r["file"] for r in june] == [_rel("flight_list", DAYS[1])]


def test_a_second_run_copies_nothing(roots):
    _run(roots)
    result = _run(roots)
    assert result["copied"] == 0 and result["replaced"] == 0 and result["present"] == 4


def test_a_day_published_again_is_replaced(roots):
    _run(roots)
    source, target = roots
    rel = _rel("flight_list", DAYS[2])
    again = pa.table({"flight_id": ["a", "b", "c"], "dof": [DAYS[2]] * 3})
    pq.write_table(again, Path(source, rel))
    result = _run(roots)
    assert result["replaced"] == 1
    assert Path(target, rel).read_bytes() == Path(source, rel).read_bytes()


def test_days_that_left_the_window_are_removed_from_the_target_only(roots):
    _run(roots)
    result = _run(roots, day=dt.date(2027, 1, 1))
    source, target = roots
    assert result["days"] == [DAYS[2]]
    assert not Path(target, "flight_list", "year=2026", "dof=2026-06-15").exists()
    assert not Path(target, "index", "flight_index_202606.parquet").exists()
    assert result["removed"] == 2
    for table in TABLES:
        assert Path(source, _rel(table, DAYS[1])).is_file()


def test_a_missing_source_file_is_skipped_and_the_day_not_listed(roots):
    source, target = roots
    missing = Path(source, _rel("flight_events", DAYS[2]))
    missing.unlink()
    result = _run(roots)
    assert result["errors"] == []
    assert any(_rel("flight_events", DAYS[2]) in s for s in result["skipped"])
    assert result["days"] == [DAYS[1]]
    catalogue = pq.read_table(Path(target, "catalogue.parquet")).column("day").to_pylist()
    assert catalogue == [DAYS[1]]
    assert not Path(target, "index", "flight_index_202611.parquet").exists()


def test_a_missing_index_month_is_skipped(roots):
    source, target = roots
    Path(source, "index", "flight_index_202611.parquet").unlink()
    result = _run(roots)
    assert result["errors"] == [] and result["days"] == list(DAYS[1:])
    assert sorted(p.name for p in Path(target, "index").iterdir()) == [
        "flight_index_202606.parquet"
    ]


def test_no_source_catalogue_is_a_quiet_no_op(tmp_path):
    source, target = tmp_path / "empty", tmp_path / "public"
    result = _run((str(source), str(target)))
    assert result["errors"] == [] and result["days"] == []
    assert result["copied"] == result["removed"] == 0
    assert not target.exists()


class _Handler(fs.FileSystemHandler):
    """A local file system that records every path it changes and can fail one copy."""

    def __init__(self, fail_on=None):
        self.local = fs.LocalFileSystem()
        self.changed = []
        self.fail_on = fail_on

    def __eq__(self, other):
        return self is other

    def __ne__(self, other):
        return self is not other

    def get_type_name(self):
        return "recording"

    def normalize_path(self, path):
        return path

    def get_file_info(self, paths):
        return self.local.get_file_info(paths)

    def get_file_info_selector(self, selector):
        return self.local.get_file_info(selector)

    def create_dir(self, path, recursive):
        self.changed.append(path)
        self.local.create_dir(path, recursive=recursive)

    def delete_dir(self, path):
        self.changed.append(path)
        self.local.delete_dir(path)

    def delete_dir_contents(self, path, missing_dir_ok=False):
        self.changed.append(path)
        self.local.delete_dir_contents(path, missing_dir_ok=missing_dir_ok)

    def delete_root_dir_contents(self):
        raise AssertionError("never deletes a root")

    def delete_file(self, path):
        self.changed.append(path)
        self.local.delete_file(path)

    def move(self, src, dest):
        self.changed.extend([src, dest])
        self.local.move(src, dest)

    def copy_file(self, src, dest):
        self.changed.append(dest)
        if self.fail_on and self.fail_on in src:
            raise PermissionError(f"access denied: {src}")
        self.local.copy_file(src, dest)

    def open_input_stream(self, path):
        return self.local.open_input_stream(path)

    def open_input_file(self, path):
        return self.local.open_input_file(path)

    def open_output_stream(self, path, metadata):
        self.changed.append(path)
        return self.local.open_output_stream(path)

    def open_append_stream(self, path, metadata):
        self.changed.append(path)
        return self.local.open_append_stream(path)


def test_the_source_is_never_written(roots):
    handler = _Handler()
    _run(roots, filesystem=fs.PyFileSystem(handler))
    _run(roots, day=dt.date(2027, 1, 1), filesystem=fs.PyFileSystem(handler))
    source, _ = roots
    assert handler.changed
    assert not [p for p in handler.changed if p.startswith(source)]


def test_a_failing_copy_is_reported_and_the_rest_done(roots):
    handler = _Handler(fail_on=_rel("flight_events", DAYS[2]))
    result = _run(roots, filesystem=fs.PyFileSystem(handler))
    assert len(result["errors"]) == 1 and "access denied" in result["errors"][0]
    assert result["days"] == [DAYS[1]]
    _, target = roots
    assert Path(target, _rel("flight_list", DAYS[1])).is_file()


class _LikeMinio(_Handler):
    """Refuses to delete a folder that still holds files, as the OpenSky MinIO refuses
    pyarrow's bulk delete (DeleteObjects without Content-MD5). Single files delete."""

    def __init__(self, fail_delete=None):
        super().__init__()
        self.fail_delete = fail_delete

    def delete_dir(self, path):
        if any(i.type == fs.FileType.File for i in self.local.get_file_info(
            fs.FileSelector(path, recursive=True)
        )):
            raise OSError("AWS Error UNKNOWN (HTTP status 400) during DeleteObjects "
                          "operation: MissingContentMD5")
        super().delete_dir(path)

    def delete_file(self, path):
        if self.fail_delete and self.fail_delete in path:
            raise PermissionError(f"access denied: {path}")
        super().delete_file(path)


def test_days_that_left_the_window_are_removed_file_by_file(roots):
    _run(roots)
    result = _run(roots, day=dt.date(2027, 1, 1), filesystem=fs.PyFileSystem(_LikeMinio()))
    _, target = roots
    assert result["errors"] == []
    assert result["removed"] == 2
    assert not Path(target, "flight_list", "year=2026", "dof=2026-06-15").exists()
    assert not Path(target, "flight_events", "year=2026", "dof=2026-06-15").exists()


def test_every_error_is_printed_with_its_reason(roots):
    _run(roots)
    lines = []
    handler = _LikeMinio(fail_delete="dof=2026-06-15")
    result = copy_to_public(
        fs.PyFileSystem(handler), *roots, dt.date(2027, 1, 1), log=lines.append
    )
    assert len(result["errors"]) == 2
    printed = "\n".join(lines)
    for error in result["errors"]:
        assert error in printed
    assert "access denied" in printed


def test_dry_run_changes_nothing(roots):
    result = _run(roots, dry_run=True)
    _, target = roots
    assert not Path(target).exists()
    assert result["copied"] == 4 and result["days"] == list(DAYS[1:])


def test_publish_public_command_is_wired():
    from opdi import orchestration

    args = orchestration._parser().parse_args(
        ["publish-public", "--day", "2026-12-03", "--months", "6", "--dry-run"]
    )
    assert args.command == "publish-public" and args.dry_run is True
    assert args.day == RUN and args.months == 6
    defaults = orchestration._parser().parse_args(["publish-public"])
    assert defaults.day is None and defaults.months == 6 and defaults.dry_run is False


def test_publish_public_runs_on_local_folders(roots, monkeypatch):
    from opdi import orchestration
    from opdi.output.schema import RELEASE

    source, target = roots
    warehouse = str(Path(source).parent.parent / "wh")
    Path(warehouse).mkdir()
    Path(source).parent.rename(Path(warehouse, RELEASE))
    monkeypatch.setattr(orchestration, "_public_filesystem", lambda config: fs.LocalFileSystem())
    code = orchestration.main(
        ["publish-public", "--warehouse", warehouse, "--day", "2026-12-03", "--target", target]
    )
    assert code == 0
    assert Path(target, _rel("flight_events", DAYS[2])).is_file()
    assert Path(target, "catalogue.parquet").is_file()


def test_the_s3_endpoint_and_ca_file_come_from_the_environment(monkeypatch):
    from opdi.output import public

    seen = {}
    monkeypatch.setattr(public.fs, "S3FileSystem", lambda **kw: seen.update(kw) or "s3")
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "id")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "secret")
    monkeypatch.delenv("OPDI_S3_ENDPOINT", raising=False)
    monkeypatch.delenv("OPDI_S3_CA_FILE", raising=False)
    public.s3_filesystem("https://s3.example.org")
    assert seen["endpoint_override"] == "https://s3.example.org"
    assert "tls_ca_file_path" not in seen and seen["access_key"] == "id"

    monkeypatch.setenv("OPDI_S3_ENDPOINT", "https://minio.internal")
    monkeypatch.setenv("OPDI_S3_CA_FILE", "/etc/cluster-ca/ca.crt")
    public.s3_filesystem("https://s3.example.org")
    assert seen["endpoint_override"] == "https://minio.internal"
    assert seen["tls_ca_file_path"] == "/etc/cluster-ca/ca.crt"


@pytest.mark.parametrize(
    "source, target",
    [
        ("eurocontrol/opdi/v2.0.0/published", "eurocontrol/opdi/v2.0.0/published"),
        ("eurocontrol/opdi/v2.0.0/published", "eurocontrol/opdi/v2.0.0/published/"),
        ("eurocontrol/opdi/v2.0.0/published", "eurocontrol/opdi/v2.0.0"),
        ("eurocontrol/opdi/v2.0.0/published", "eurocontrol/opdi/v2.0.0/published/copy"),
        ("eurocontrol/opdi/v2.0.0/published", "eurocontrol/elsewhere"),
    ],
)
def test_a_target_in_the_source_bucket_is_refused(source, target):
    from opdi.output.public import check_paths

    with pytest.raises(ValueError, match="refus"):
        check_paths(source, target)


def test_a_target_in_another_bucket_is_accepted():
    from opdi.output.public import check_paths

    check_paths("eurocontrol/opdi/v2.0.0/published", "eurocontrol-public/opdi/v2.0.0")


def test_a_target_overlapping_the_source_changes_nothing(roots):
    source, _ = roots
    before = {p: Path(source, p).read_bytes() for p in _files(source)}
    with pytest.raises(ValueError, match="refus"):
        _run((source, source))
    with pytest.raises(ValueError, match="refus"):
        _run((source, str(Path(source).parent)))
    assert {p: Path(source, p).read_bytes() for p in _files(source)} == before


class _Flaky(_Handler):
    """Raises on looking at paths under one folder, or on reading one file."""

    def __init__(self, info_under=None, read=None):
        super().__init__()
        self.info_under, self.read = info_under, read

    def get_file_info(self, paths):
        if self.info_under and any(p.startswith(self.info_under) for p in paths):
            raise OSError("transient")
        return super().get_file_info(paths)

    def open_input_file(self, path):
        if self.read and self.read in path:
            raise OSError("transient read")
        return super().open_input_file(path)


def _catalogue_days(target):
    return pq.read_table(Path(target, "catalogue.parquet")).column("day").to_pylist()


def test_errors_never_drop_days_whose_files_are_there(roots):
    source, target = roots
    _run(roots)
    flaky = fs.PyFileSystem(_Flaky(info_under=f"{target}/flight_events"))
    result = _run(roots, filesystem=flaky)
    assert result["errors"]
    assert _catalogue_days(target) == list(DAYS[1:])
    assert sorted(p.name for p in Path(target, "index").iterdir()) == [
        "flight_index_202606.parquet",
        "flight_index_202611.parquet",
    ]


def test_an_index_that_cannot_be_read_keeps_the_public_one(roots):
    source, target = roots
    _run(roots)
    before = Path(target, "index", "flight_index_202611.parquet").read_bytes()
    flaky = fs.PyFileSystem(_Flaky(read="flight_index_202611"))
    result = _run(roots, filesystem=flaky)
    assert result["errors"]
    assert Path(target, "index", "flight_index_202611.parquet").read_bytes() == before


def test_an_index_whose_days_are_all_there_is_copied_as_it_is(roots):
    source, target = roots
    _run(roots)
    name = "flight_index_202611.parquet"
    assert Path(target, "index", name).read_bytes() == Path(source, "index", name).read_bytes()


def test_an_index_with_days_outside_the_window_keeps_only_the_days_there(roots):
    source, target = roots
    early = dt.date(2026, 6, 1)  # before the window, which starts on 2026-06-03
    rows = [
        {"flight_id": "f-early", "dof": early, "file": _rel("flight_list", early)},
        {"flight_id": f"f-{DAYS[1]}", "dof": DAYS[1], "file": _rel("flight_list", DAYS[1])},
    ]
    pq.write_table(pa.Table.from_pylist(rows), Path(source, "index", "flight_index_202606.parquet"))
    _run(roots)
    june = pq.read_table(Path(target, "index", "flight_index_202606.parquet")).to_pylist()
    assert [r["flight_id"] for r in june] == [f"f-{DAYS[1]}"]


def test_an_index_is_never_read_whole_into_memory(roots, monkeypatch):
    """A month's index is about 6 million rows: it is copied or filtered in batches."""
    real = pq.read_table

    def guarded(path, *args, **kwargs):
        assert "/index/" not in str(path), f"read whole: {path}"
        return real(path, *args, **kwargs)

    monkeypatch.setattr(pq, "read_table", guarded)
    source, target = roots
    early = dt.date(2026, 6, 1)
    rows = [
        {"flight_id": "f-early", "dof": early, "file": _rel("flight_list", early)},
        {"flight_id": f"f-{DAYS[1]}", "dof": DAYS[1], "file": _rel("flight_list", DAYS[1])},
    ]
    pq.write_table(pa.Table.from_pylist(rows), Path(source, "index", "flight_index_202606.parquet"))
    result = _run(roots)
    assert result["errors"] == []
    assert sorted(p.name for p in Path(target, "index").iterdir()) == [
        "flight_index_202606.parquet",
        "flight_index_202611.parquet",
    ]
