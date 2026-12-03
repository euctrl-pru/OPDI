"""Tests for moving published files from the flat layout into the partition folders."""

import shutil
from pathlib import Path
from types import SimpleNamespace

import pytest
from test_published_build import DAY, NEXT, _Storage, _working_tables

from opdi import orchestration
from opdi.output.published import (
    PUBLISHED_TABLES,
    PublishedLayout,
    migrate_to_hive,
    publish_day,
)

NEW_LAYOUT = [
    "catalogue.parquet",
    "flight_events/year=2026/dof=2026-06-14/flight_events_20260614.parquet",
    "flight_events/year=2026/dof=2026-06-15/flight_events_20260615.parquet",
    "flight_list/year=2026/dof=2026-06-14/flight_list_20260614.parquet",
    "flight_list/year=2026/dof=2026-06-15/flight_list_20260615.parquet",
    "index/flight_index_202606.parquet",
]


def _parquet_files(root):
    return sorted(p.relative_to(root).as_posix() for p in Path(root).rglob("*.parquet"))


def _new(layout, table, day):
    return getattr(layout, table)(day)


def _legacy(layout, table, day):
    return getattr(layout, f"legacy_{table}")(day)


@pytest.fixture(scope="module")
def published(spark, tmp_path_factory):
    """Two days published in the partition folders, kept as a template."""
    root = tmp_path_factory.mktemp("template") / "published"
    layout = PublishedLayout(str(root))
    storage = _Storage(_working_tables(spark))
    publish_day(spark, storage, DAY, layout, commit="abc")
    publish_day(spark, storage, NEXT, layout, commit="abc")
    return root


@pytest.fixture()
def flat(spark, published, tmp_path):
    """A copy of the two days in the flat layout of before the partition folders."""
    root = tmp_path / "published"
    shutil.copytree(published, root)
    layout = PublishedLayout(str(root))
    for table in PUBLISHED_TABLES:
        for day in (DAY, NEXT):
            Path(_new(layout, table, day)).rename(_legacy(layout, table, day))
        shutil.rmtree(root / table / "year=2026")
    _flat_index(spark, layout)
    return layout


def _flat_index(spark, layout):
    """Give the June index the flat paths it had before the partition folders."""
    from pyspark.sql import functions as F

    from opdi.output.published import write_single_file

    path = layout.flight_index(DAY)
    index = spark.read.parquet(path).withColumn(
        "file", F.regexp_replace("file", "year=[0-9]{4}/dof=[0-9-]{10}/", "")
    )
    write_single_file(index, path, tmp_root=layout.tmp)


def _index_files(spark, layout):
    return {r["file"] for r in spark.read.parquet(layout.flight_index(DAY)).collect()}


def test_migration_moves_flat_files_and_rebuilds_the_index(spark, flat):
    result = migrate_to_hive(spark, flat)
    assert _parquet_files(flat.root) == NEW_LAYOUT
    assert result["moved"] == 4 and result["skipped"] == 0
    assert result["months"] == ["2026-06"] and result["left"] == []
    files = {r["file"] for r in spark.read.parquet(flat.flight_index(DAY)).collect()}
    assert files == {
        "flight_list/year=2026/dof=2026-06-14/flight_list_20260614.parquet",
        "flight_list/year=2026/dof=2026-06-15/flight_list_20260615.parquet",
    }


def test_migration_is_a_move_not_a_rewrite(spark, flat):
    days = (DAY, NEXT)
    before = {
        (t, d): Path(_legacy(flat, t, d)).read_bytes() for t in PUBLISHED_TABLES for d in days
    }
    migrate_to_hive(spark, flat)
    for (t, d), data in before.items():
        assert Path(_new(flat, t, d)).read_bytes() == data


def test_migration_dry_run_changes_nothing(spark, flat):
    before = _parquet_files(flat.root)
    result = migrate_to_hive(spark, flat, dry_run=True)
    assert _parquet_files(flat.root) == before
    assert result["moved"] == 4
    assert not Path(flat.state, "publish.lock").exists()


def test_migration_again_is_a_no_op(spark, flat):
    migrate_to_hive(spark, flat)
    result = migrate_to_hive(spark, flat)
    assert result == {"moved": 0, "skipped": 0, "months": [], "left": []}
    assert _parquet_files(flat.root) == NEW_LAYOUT


def test_migration_finishes_a_half_done_move(spark, flat):
    src, dst = _legacy(flat, "flight_list", DAY), _new(flat, "flight_list", DAY)
    Path(dst).parent.mkdir(parents=True)
    shutil.copyfile(src, dst)
    result = migrate_to_hive(spark, flat)
    assert not Path(src).exists() and Path(dst).is_file()
    assert result["skipped"] == 1 and result["moved"] == 3
    assert _parquet_files(flat.root) == NEW_LAYOUT


def test_migration_stops_when_both_copies_differ(spark, flat):
    src, dst = _legacy(flat, "flight_list", DAY), _new(flat, "flight_list", DAY)
    Path(dst).parent.mkdir(parents=True)
    Path(dst).write_bytes(b"something else")
    with pytest.raises(RuntimeError) as err:
        migrate_to_hive(spark, flat)
    assert src in str(err.value) and dst in str(err.value)
    assert Path(src).is_file()
    assert not Path(flat.state, "publish.lock").exists()


def test_published_days_sees_migrated_days(spark, flat):
    migrate_to_hive(spark, flat)
    storage = SimpleNamespace(spark=spark, base_path=str(Path(flat.root).parent))
    assert orchestration.published_days(storage) == {DAY, NEXT}


def test_migrate_hive_command_is_wired():
    args = orchestration._parser().parse_args(["migrate-hive", "--dry-run"])
    assert args.command == "migrate-hive" and args.dry_run is True
    assert orchestration._parser().parse_args(["migrate-hive"]).dry_run is False


def test_a_rerun_after_the_moves_rebuilds_an_index_left_with_flat_paths(spark, flat):
    # A first run moved every file, then stopped before rebuilding the indexes.
    for table in PUBLISHED_TABLES:
        for day in (DAY, NEXT):
            Path(_new(flat, table, day)).parent.mkdir(parents=True, exist_ok=True)
            Path(_legacy(flat, table, day)).rename(_new(flat, table, day))
    assert all("year=" not in f for f in _index_files(spark, flat))
    result = migrate_to_hive(spark, flat)
    assert result["moved"] == 0 and result["months"] == ["2026-06"]
    assert _index_files(spark, flat) == {
        "flight_list/year=2026/dof=2026-06-14/flight_list_20260614.parquet",
        "flight_list/year=2026/dof=2026-06-15/flight_list_20260615.parquet",
    }


def test_publishing_a_day_still_in_the_flat_layout_asks_for_the_migration(spark, flat):
    storage = _Storage(_working_tables(spark))
    with pytest.raises(ValueError, match="migrate-hive"):
        publish_day(spark, storage, DAY, flat, commit="abc")
    assert not Path(flat.flight_list(DAY)).exists()
    assert Path(flat.legacy_flight_list(DAY)).is_file()
    assert not Path(flat.state, "publish.lock").exists()
