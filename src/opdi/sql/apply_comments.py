"""Bring the comments of the published Trino tables up to date with the schema.

The descriptions of the published columns live in :mod:`opdi.output.schema`.
``CREATE TABLE IF NOT EXISTS`` (``sql/trino/tables.sql``) leaves a table that
already exists unchanged, so after the descriptions change the comments on
the Trino instance are out of date. This command reads the comments that are
there, compares them with :func:`opdi.sql.render.comment_statements`, and runs
only the ``COMMENT ON`` statements whose text differs.

Usage::

    # show what would change, run nothing
    python -m opdi.sql.apply_comments --user <name> --dry-run

    # apply the changes
    python -m opdi.sql.apply_comments --user <name>

The defaults connect to the OpenSky Network's Trino instance
(``trino.opensky-network.org``) with OAuth2 browser login, the same flow as
``trino --external-authentication``. ``--catalog`` and ``--schema`` default to
the names in :mod:`opdi.sql.render`. The user needs the right to comment on
the tables.

Needs the ``trino`` Python client: ``pip install 'opdi[trino]'``.
"""

import argparse
import sys
from typing import Dict, List, Optional, Tuple

from opdi.sql.render import DEFAULT_CATALOG, DEFAULT_SCHEMA, comment_statements

#: Current comments on the instance: ``(table, column)`` -> comment, with
#: ``column`` ``None`` for the table's own comment. A missing key means the
#: table or column does not exist there.
Current = Dict[Tuple[str, Optional[str]], Optional[str]]


def changed_statements(
    current: Current, catalog: str = DEFAULT_CATALOG, schema: str = DEFAULT_SCHEMA
) -> Tuple[List[str], List[str]]:
    """The statements to run, and the columns that are missing on the instance.

    Args:
        current: The comments now on the instance (see :data:`Current`).
        catalog: Trino catalog of the tables.
        schema: Trino schema of the tables.

    Returns:
        ``(statements, missing)``: the ``COMMENT ON`` statements whose
        comment differs from the one on the instance, and the
        ``table.column`` names declared in the schema but not found there
        (no statement can set their comment).
    """
    statements: List[str] = []
    missing: List[str] = []
    tables_found = {table for table, _ in current}
    for table, column, comment, statement in comment_statements(catalog, schema):
        if table not in tables_found:
            if column is None:
                missing.append(table)
            continue
        key = (table, column)
        if key not in current:
            missing.append(f"{table}.{column}")
            continue
        if (current[key] or "") != comment:
            statements.append(statement)
    return statements, missing


def read_current(cursor, catalog: str, schema: str) -> Current:
    """The comments now on the instance, for the published tables."""
    current: Current = {}
    tables = sorted({table for table, _, _, _ in comment_statements(catalog, schema)})
    for table in tables:
        try:
            cursor.execute(f"SHOW COLUMNS FROM {catalog}.{schema}.{table}")
            rows = cursor.fetchall()
        except Exception as exc:  # noqa: BLE001 - a missing table is reported, not fatal
            print(f"skip {table}: {exc}", file=sys.stderr)
            continue
        # SHOW COLUMNS gives Column, Type, Extra, Comment.
        for row in rows:
            current[(table, row[0])] = row[3] if len(row) > 3 else None
        cursor.execute(
            "SELECT comment FROM system.metadata.table_comments "
            "WHERE catalog_name = ? AND schema_name = ? AND table_name = ?",
            (catalog, schema, table),
        )
        found = cursor.fetchall()
        current[(table, None)] = found[0][0] if found else None
    return current


def connect(host: str, port: int, user: str, catalog: str, schema: str, oauth: bool):
    """A DB-API connection to Trino."""
    try:
        import trino
        from trino.auth import OAuth2Authentication
    except ImportError:
        raise SystemExit(
            "The trino Python client is needed: pip install 'opdi[trino]' (or pip install trino)."
        )
    return trino.dbapi.connect(
        host=host,
        port=port,
        user=user,
        catalog=catalog,
        schema=schema,
        http_scheme="https" if port == 443 else "http",
        auth=OAuth2Authentication() if oauth else None,
    )


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(
        description="Update the comments of the published OPDI tables on Trino."
    )
    parser.add_argument("--host", default="trino.opensky-network.org", help="Trino host.")
    parser.add_argument("--port", type=int, default=443, help="Trino port (443: https).")
    parser.add_argument("--user", required=True, help="Trino user name.")
    parser.add_argument("--catalog", default=DEFAULT_CATALOG, help="Trino catalog.")
    parser.add_argument("--schema", default=DEFAULT_SCHEMA, help="Trino schema.")
    parser.add_argument(
        "--no-oauth", action="store_true", help="Connect without OAuth2 (local instances)."
    )
    parser.add_argument(
        "--dry-run", action="store_true", help="Print the statements, run nothing."
    )
    args = parser.parse_args(argv)

    conn = connect(args.host, args.port, args.user, args.catalog, args.schema, not args.no_oauth)
    cursor = conn.cursor()
    current = read_current(cursor, args.catalog, args.schema)
    statements, missing = changed_statements(current, args.catalog, args.schema)

    for name in missing:
        print(f"not on the instance: {name}", file=sys.stderr)
    if not statements:
        print("All comments are up to date.")
        return 0
    for statement in statements:
        print(statement)
        if not args.dry_run:
            cursor.execute(statement)
            cursor.fetchall()
    verb = "would change" if args.dry_run else "changed"
    print(f"{len(statements)} comment(s) {verb}.", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
