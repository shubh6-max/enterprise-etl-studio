"""Export SQL Server tables to Parquet for local ingestion (dev tooling, read-only, not audited).

Usage:
    .venv/Scripts/python.exe backend/scripts/export_to_parquet.py \
        --database SalesDemo --schema dbo --out-dir data/parquet
"""

import argparse
import os
import re
import sys
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pyodbc  # type: ignore[import-not-found]  # ships pyodbc.pyi but no py.typed

from etl_studio.logging import redact_text
from etl_studio.safety import DbApiConnection
from etl_studio.safety.sql_guard import quote_ident

_UNSAFE_FILENAME_CHARS = re.compile(r'[<>:"/\\|?*]')


def export_table(
    conn: DbApiConnection, select_sql: str, out_path: Path, batch_size: int = 50_000
) -> int:
    """Stream ``select_sql`` into a Parquet file at ``out_path``; return the row count.

    The Arrow schema comes from the first batch (null-only columns become strings) and later
    batches are cast to it. ponytail: a later value that can't cast (e.g. a wider DECIMAL than
    the first batch saw) raises; pass a larger --batch-size or an explicit CAST if that bites.
    """
    if batch_size < 1:
        raise ValueError("The batch size must be at least 1.")
    cursor = conn.cursor()
    try:
        cursor.execute(select_sql)
        names = [d[0] for d in cursor.description]
        writer: pq.ParquetWriter | None = None
        total = 0
        try:
            while rows := cursor.fetchmany(batch_size):
                batch = pa.table({n: [r[i] for r in rows] for i, n in enumerate(names)})
                if writer is None:
                    schema = pa.schema(
                        f.with_type(pa.string()) if pa.types.is_null(f.type) else f
                        for f in batch.schema
                    )
                    writer = pq.ParquetWriter(out_path, schema)
                writer.write_table(batch.cast(writer.schema))
                total += len(rows)
            if writer is None:  # empty result: keep the columns, all strings
                writer = pq.ParquetWriter(out_path, pa.schema((n, pa.string()) for n in names))
        finally:
            if writer is not None:
                writer.close()
        return total
    finally:
        cursor.close()


def output_name(schema: str, table: str) -> str:
    """``<schema>.<table>.parquet`` with characters Windows forbids in file names replaced."""
    return _UNSAFE_FILENAME_CHARS.sub("_", f"{schema}.{table}") + ".parquet"


def _list_tables(conn: DbApiConnection, database: str, schema: str) -> list[str]:
    cursor = conn.cursor()
    try:
        cursor.execute(
            f"SELECT TABLE_NAME FROM {quote_ident(database, 'tsql')}.INFORMATION_SCHEMA.TABLES "  # noqa: S608 - quoted identifier, schema bound
            "WHERE TABLE_SCHEMA = ? AND TABLE_TYPE = 'BASE TABLE' ORDER BY TABLE_NAME",
            (schema,),
        )
        return [row[0] for row in cursor.fetchall()]
    finally:
        cursor.close()


def _parse(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Export SQL Server tables to Parquet files.")
    parser.add_argument("--dsn-env", default="ETL_SQLSERVER_DSN")
    parser.add_argument("--database", required=True)
    parser.add_argument("--schema", required=True)
    parser.add_argument("--tables", help="Comma-separated; default: every base table")
    parser.add_argument("--out-dir", required=True, type=Path)
    parser.add_argument("--batch-size", type=int, default=50_000)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    try:
        args = _parse(argv)
    except SystemExit as exc:  # argparse exits on bad args or --help; return its code instead
        return exc.code if isinstance(exc.code, int) else 2
    dsn = os.environ.get(args.dsn_env, "").strip()
    if not dsn:
        print(
            f"Set the environment variable {args.dsn_env} to the connection string.",
            file=sys.stderr,
        )
        return 2
    try:
        conn: Any = pyodbc.connect(dsn, timeout=10)
    except Exception as exc:  # driver errors can quote the connection string
        print(f"Could not connect: {redact_text(str(exc))}", file=sys.stderr)
        return 1
    try:
        tables = (
            [t.strip() for t in args.tables.split(",") if t.strip()]
            if args.tables
            else _list_tables(conn, args.database, args.schema)
        )
        args.out_dir.mkdir(parents=True, exist_ok=True)
        qualified = f"{quote_ident(args.database, 'tsql')}.{quote_ident(args.schema, 'tsql')}"
        for table in tables:
            sql = f"SELECT * FROM {qualified}.{quote_ident(table, 'tsql')}"  # noqa: S608 - all quoted identifiers
            path = args.out_dir / output_name(args.schema, table)
            n = export_table(conn, sql, path, args.batch_size)
            print(f"{args.schema}.{table}: {n} rows")
    except Exception as exc:
        print(f"Export failed: {redact_text(str(exc))}", file=sys.stderr)
        return 1
    finally:
        conn.close()
    return 0
