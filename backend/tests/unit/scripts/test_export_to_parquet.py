"""Parquet export dev tool (logic in etl_studio.devtools.parquet_export, per ruling R6)."""

import sqlite3
from pathlib import Path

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
