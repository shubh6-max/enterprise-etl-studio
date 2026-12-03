"""Parquet export dev tool (logic in etl_studio.devtools.parquet_export, per ruling R6)."""

import sqlite3
from decimal import Decimal
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from etl_studio.devtools.parquet_export import export_table, main, output_name


def _db(rows: list[tuple[object, object]]) -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE t (id INTEGER, name TEXT)")
    conn.executemany("INSERT INTO t VALUES (?, ?)", rows)
    return conn


def test_export_table_roundtrip(tmp_path: Path) -> None:
    conn = _db([(i, f"n{i}") for i in range(7)])
    n = export_table(conn, "SELECT id, name FROM t", tmp_path / "t.parquet", batch_size=3)
    table = pq.read_table(tmp_path / "t.parquet")
    assert n == 7 and table.num_rows == 7 and table.column_names == ["id", "name"]
    assert table.column("id").to_pylist() == list(range(7))


def test_export_empty_table_writes_schema_only(tmp_path: Path) -> None:
    n = export_table(_db([]), "SELECT id, name FROM t", tmp_path / "e.parquet")
    table = pq.read_table(tmp_path / "e.parquet")
    assert n == 0 and table.num_rows == 0 and table.column_names == ["id", "name"]
    assert table.schema.field("id").type == pa.string()


def test_null_only_first_batch_does_not_break_later_batches(tmp_path: Path) -> None:
    conn = _db([(1, None), (2, None), (3, "late"), (4, "value")])
    n = export_table(conn, "SELECT id, name FROM t", tmp_path / "n.parquet", batch_size=2)
    assert n == 4
    assert pq.read_table(tmp_path / "n.parquet").column("name").to_pylist() == [
        None,
        None,
        "late",
        "value",
    ]


class _FakeCursor:
    """pyodbc-shaped cursor: description carries precision/scale; batches come from a list."""

    def __init__(self, description: list[tuple[Any, ...]], batches: list[Any]) -> None:
        self.description = description
        self._batches = batches

    def execute(self, sql: str) -> None:
        pass

    def fetchmany(self, size: int) -> list[tuple[Any, ...]]:
        item = self._batches.pop(0) if self._batches else []
        if isinstance(item, Exception):
            raise item
        return list(item)

    def close(self) -> None:
        pass


class _FakeConn:
    def __init__(self, cursor: _FakeCursor) -> None:
        self._cursor = cursor

    def cursor(self) -> _FakeCursor:
        return self._cursor

    def commit(self) -> None: ...
    def rollback(self) -> None: ...
    def close(self) -> None: ...


_AMOUNT = ("amount", Decimal, None, 12, 12, 2, True)


def test_decimal_precision_comes_from_the_column_not_the_first_batch(tmp_path: Path) -> None:
    # Final review Important 2: a wider value after the first batch used to raise ArrowInvalid.
    cursor = _FakeCursor(
        [_AMOUNT], [[(Decimal("12.50"),), (Decimal("9.99"),)], [(Decimal("12345.67"),)]]
    )
    n = export_table(_FakeConn(cursor), "SELECT amount FROM t", tmp_path / "d.parquet", 2)
    table = pq.read_table(tmp_path / "d.parquet")
    assert n == 3 and table.schema.field("amount").type == pa.decimal128(12, 2)
    assert table.column("amount").to_pylist()[-1] == Decimal("12345.67")


def test_failed_export_leaves_no_file(tmp_path: Path) -> None:
    out = tmp_path / "f.parquet"
    cursor = _FakeCursor([_AMOUNT], [[(Decimal("1.00"),)], RuntimeError("connection dropped")])
    with pytest.raises(RuntimeError):
        export_table(_FakeConn(cursor), "SELECT amount FROM t", out, 1)
    assert list(tmp_path.iterdir()) == []  # neither the target nor a temp file


def test_batch_size_must_be_positive(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="batch size"):
        export_table(_db([]), "SELECT id FROM t", tmp_path / "x.parquet", batch_size=0)


def test_main_requires_out_dir(capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["--database", "X", "--schema", "dbo"]) == 2
    assert "--out-dir" in capsys.readouterr().err


def test_main_missing_env_var_names_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.delenv("ETL_SQLSERVER_DSN", raising=False)
    args = ["--database", "X", "--schema", "dbo", "--out-dir", str(tmp_path)]
    assert main(args) == 2
    assert "ETL_SQLSERVER_DSN" in capsys.readouterr().err


def test_main_connect_error_is_redacted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("ETL_SQLSERVER_DSN", "Server=x;PWD=hunter2")

    def fail(*_: object, **__: object) -> None:
        raise Exception("Login failed. Server=x;PWD=hunter2")

    monkeypatch.setattr("pyodbc.connect", fail)
    args = ["--database", "X", "--schema", "dbo", "--out-dir", str(tmp_path)]
    assert main(args) == 1
    err = capsys.readouterr().err
    assert "hunter2" not in err and "Login failed" in err


def test_output_name_is_safe_on_windows() -> None:
    assert output_name("dbo", "Order Lines") == "dbo.Order Lines.parquet"
    assert output_name("dbo", 'a/b\\c:d*e?"f<g>h|i') == "dbo.a_b_c_d_e__f_g_h_i.parquet"
