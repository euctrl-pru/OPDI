"""The Trino table and view definitions shipped with the package."""

from pathlib import Path

import pytest

from opdi.output.schema import FLIGHT_EVENTS, FLIGHT_INDEX, FLIGHT_LIST, MEASUREMENT_COLUMNS
from opdi.sql import render

SQL = Path(render.__file__).resolve().parent


def test_the_checked_in_files_equal_a_fresh_render():
    assert (SQL / "trino" / "tables.sql").read_text() == render.trino_tables()
    assert (SQL / "trino" / "views.sql").read_text() == render.trino_views()
    assert (SQL / "views.sql").read_text() == render.duckdb_views_template()


@pytest.mark.parametrize(
    "table, columns",
    [
        ("flight_list", FLIGHT_LIST),
        ("flight_events", FLIGHT_EVENTS),
        ("flight_index", FLIGHT_INDEX),
    ],
)
def test_every_column_appears_with_its_comment(table, columns):
    text = render.trino_tables()
    block = text[text.index(f"minio.opdi.{table} (") :]
    block = block[: block.index(";")]
    for c in columns:
        comment = render.short_comment(c.description).replace("'", "''")
        assert f"    {c.name} " in block, c.name
        assert f"COMMENT '{comment}'" in block, c.name
    folder = "index" if table == "flight_index" else table
    assert f"external_location = 's3a://eurocontrol/opdi/v2.0.0/published/{folder}'" in block


def test_catalog_schema_and_location_are_arguments():
    text = render.trino_tables("lake", "research", "s3a://b/p/")
    assert "lake.research.flight_list (" in text
    assert "'s3a://b/p/flight_events'" in text
    assert "minio" not in text.split("\n\n", 1)[1]
    views = render.trino_views("lake", "research")
    assert "FROM lake.research.flight_events" in views


def test_the_measurements_view_lists_every_measurement():
    views = render.trino_views()
    for c in MEASUREMENT_COLUMNS:
        assert c.name in views and f"'{c.source}'" in views


def test_the_statements_parse_as_trino():
    sqlglot = pytest.importorskip("sqlglot")
    for text in (render.trino_tables(), render.trino_views()):
        statements = [s for s in sqlglot.parse(text, read="trino") if s is not None]
        assert len(statements) == 3


def test_the_duckdb_template_parses():
    sqlglot = pytest.importorskip("sqlglot")
    text = render.duckdb_views_template()
    text = text.replace(render.FLIGHT_LIST_FILES, "['a.parquet']")
    text = text.replace(render.FLIGHT_EVENTS_FILES, "['b.parquet']")
    text = text.replace(render.FLIGHT_INDEX_FILES, "['c.parquet']")
    statements = [s for s in sqlglot.parse(text, read="duckdb") if s is not None]
    assert len(statements) == 6


def test_every_comment_fits_the_metastore_limit():
    """The Hive metastore keeps at most 256 characters of a comment."""
    import re

    text = render.trino_tables()
    comments = [c.replace("''", "'") for c in re.findall(r"COMMENT '((?:[^']|'')*)'", text)]
    assert comments and max(len(c) for c in comments) <= render.COMMENT_LIMIT == 256
    long = next(c for c in FLIGHT_LIST if c.name == "adep_source")
    assert len(long.description) > 256
    short = render.short_comment(long.description)
    assert long.description.startswith(short.rstrip("."))
    assert short.endswith(".") and len(short) <= 256


def test_a_comment_without_a_short_sentence_is_cut_at_a_word():
    text = "word " * 80
    short = render.short_comment(text)
    assert len(short) <= 256 and short.endswith("...") and " wor..." not in short


# --- comments of existing tables ----------------------------------------------


def test_comments_file_equals_a_fresh_render():
    assert (SQL / "trino" / "comments.sql").read_text() == render.trino_comments()


@pytest.mark.parametrize(
    "table, columns",
    [
        ("flight_list", FLIGHT_LIST),
        ("flight_events", FLIGHT_EVENTS),
        ("flight_index", FLIGHT_INDEX),
    ],
)
def test_every_column_has_a_comment_statement(table, columns):
    text = render.trino_comments()
    assert f"COMMENT ON TABLE minio.opdi.{table} IS '" in text
    for c in columns:
        comment = render.short_comment(c.description).replace("'", "''")
        assert f"COMMENT ON COLUMN minio.opdi.{table}.{c.name} IS '{comment}';" in text, c.name


def test_only_differing_comments_are_applied():
    from opdi.sql.apply_comments import changed_statements

    statements = render.comment_statements()
    current = {(t, c): text for t, c, text, _ in statements}
    assert changed_statements(current) == ([], [])

    first_column = next(s for s in statements if s[0] == "flight_list" and s[1] is not None)
    current[(first_column[0], first_column[1])] = "an old comment"
    del current[("flight_events", "info")]
    todo, missing = changed_statements(current)
    assert todo == [first_column[3]]
    assert missing == ["flight_events.info"]


def test_a_table_missing_on_the_instance_is_reported_once():
    from opdi.sql.apply_comments import changed_statements

    current = {(t, c): text for t, c, text, _ in render.comment_statements() if t != "flight_index"}
    todo, missing = changed_statements(current)
    assert todo == []
    assert missing == ["flight_index"]


def _block(table):
    text = render.trino_tables()
    block = text[text.index(f"minio.opdi.{table} (") :]
    return block[: block.index(";")]


@pytest.mark.parametrize("table", ["flight_list", "flight_events"])
def test_daily_tables_are_partitioned_by_year_and_dof(table):
    block = _block(table)
    assert "partitioned_by = ARRAY['year', 'dof']" in block
    columns = [line.split()[0] for line in block.split(")\nCOMMENT")[0].splitlines()[1:]]
    assert columns[-2:] == ["year", "dof"]
    assert columns.count("dof") == 1
    import re

    assert re.search(r"^ +year +integer COMMENT ", block, re.M)
    assert re.search(r"^ +dof +date COMMENT ", block, re.M)


def test_the_index_is_not_partitioned():
    assert "partitioned_by" not in _block("flight_index")


def test_the_year_column_has_a_comment_statement():
    names = {(t, c) for t, c, _, _ in render.comment_statements()}
    assert ("flight_list", "year") in names and ("flight_events", "year") in names
