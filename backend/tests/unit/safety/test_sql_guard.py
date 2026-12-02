import dataclasses
import hashlib

import pytest

from etl_studio.safety.sql_guard import (
    GuardContext,
    Operation,
    SqlRejected,
    check_statement,
    quote_ident,
    sql_hash,
)

CTX = GuardContext(
    dialect="tsql",
    target_database="ETL_STUDIO",
    target_schema="etl",
    scratch_schema="scratch",
    row_limit=100,
)
SQLITE = dataclasses.replace(CTX, dialect="sqlite", target_database=None)


# --- Brief tests -----------------------------------------------------------------------------


def test_read_allows_select_and_applies_row_limit() -> None:
    out = check_statement("SELECT id FROM fixture.orders", Operation.READ, CTX)
    assert "TOP 100" in out.upper()


def test_read_keeps_smaller_existing_limit() -> None:
    out = check_statement("SELECT TOP 5 id FROM fixture.orders", Operation.READ, CTX).upper()
    assert "TOP 5" in out and "TOP 100" not in out


def test_read_allows_cte_and_union() -> None:
    check_statement(
        "WITH a AS (SELECT 1 AS x) SELECT x FROM a UNION ALL SELECT 2", Operation.READ, CTX
    )


@pytest.mark.parametrize(
    "sql",
    [
        "INSERT INTO etl.t VALUES (1)",
        "UPDATE etl.t SET a = 1",
        "DELETE FROM etl.t",
        "DROP TABLE etl.t",
        "CREATE TABLE etl.t (a INT)",
        "TRUNCATE TABLE etl.t",
        "MERGE etl.t AS t USING fixture.s AS s ON t.id = s.id WHEN MATCHED THEN DELETE;",
        "EXEC sp_who",
        "SELECT * INTO scratch.copy FROM fixture.orders",
        "SELECT * FROM OPENROWSET(BULK 'C:\\x.csv', SINGLE_CLOB) AS f",
        "SELECT * FROM remote.db.dbo.t",
    ],
)
def test_read_rejects_writes_and_escapes(sql: str) -> None:
    with pytest.raises(SqlRejected):
        check_statement(sql, Operation.READ, CTX)


@pytest.mark.parametrize("sql", ["SELECT 1; DROP TABLE etl.t", "SELECT 1\nGO\nSELECT 2"])
def test_rejects_multiple_statements(sql: str) -> None:
    with pytest.raises(SqlRejected):
        check_statement(sql, Operation.READ, CTX)


def test_rejects_unparseable() -> None:
    with pytest.raises(SqlRejected):
        check_statement("SELEC FROM", Operation.READ, CTX)


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT * INTO scratch.stg_orders FROM fixture.orders",
        "DROP TABLE scratch.stg_orders",
        "CREATE TABLE scratch.t (a INT)",
        "INSERT INTO scratch.t SELECT 1",
        "DROP TABLE ETL_STUDIO.scratch.t",
    ],
)
def test_scratch_write_allows_scratch_schema(sql: str) -> None:
    check_statement(sql, Operation.SCRATCH_WRITE, CTX)


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT * INTO etl.stg_orders FROM fixture.orders",
        "DROP TABLE etl.t",
        "INSERT INTO dbo.t SELECT 1",
        "DROP TABLE OtherDb.scratch.t",
        "CREATE TABLE t (a INT)",
    ],
)
def test_scratch_write_rejects_other_schemas(sql: str) -> None:
    with pytest.raises(SqlRejected):
        check_statement(sql, Operation.SCRATCH_WRITE, CTX)


def test_deploy_allows_only_approved_objects() -> None:
    ctx = dataclasses.replace(CTX, approved_objects=frozenset({"etl.fct_revenue"}))
    check_statement("DROP TABLE etl.fct_revenue", Operation.DEPLOY, ctx)
    with pytest.raises(SqlRejected):
        check_statement("DROP TABLE etl.other", Operation.DEPLOY, ctx)


def test_deploy_rejects_everything_without_approved_objects() -> None:
    with pytest.raises(SqlRejected):
        check_statement("DROP TABLE etl.fct_revenue", Operation.DEPLOY, CTX)


def test_quote_ident_tsql_brackets() -> None:
    assert quote_ident("Order Lines", "tsql") == "[Order Lines]"


def test_quote_ident_escapes_closing_bracket() -> None:
    assert quote_ident("x]; DROP TABLE y --", "tsql") == "[x]]; DROP TABLE y --]"


def test_sql_hash_is_stable_sha256() -> None:
    assert sql_hash("SELECT 1") == hashlib.sha256(b"SELECT 1").hexdigest()


# --- Review focus: writes hidden inside reads, batches, hostile input -------------------------


@pytest.mark.parametrize(
    ("sql", "dialect"),
    [
        ("WITH x AS (DELETE FROM t RETURNING *) SELECT * FROM x", "postgres"),
        ("WITH x AS (INSERT INTO t VALUES (1) RETURNING *) SELECT * FROM x", "postgres"),
        ("SELECT * FROM (SELECT * INTO scratch.x FROM t) AS q", "tsql"),
        ("SELECT * INTO scratch.t FROM x UNION SELECT * FROM y", "tsql"),
        ("exec sp_who", "tsql"),
        ("EXECUTE sp_who", "tsql"),
        ("EXEC('DROP TABLE etl.t')", "tsql"),
        ("SELECT * FROM openquery(srv, 'select 1')", "tsql"),
        ("SELECT * FROM OPENROWSET('SQLNCLI', 'Server=x;', 'SELECT 1') AS f", "tsql"),
        ("SELECT [OpenRowSet](1)", "tsql"),
        ("SELECT * FROM OPENDATASOURCE('SQLNCLI', 'Data Source=x').db.dbo.t", "tsql"),
        ("SELECT * FROM a.b.c.d.e", "tsql"),
        # Four-part linked-server names with defaulted parts; sqlglot drops empty parts.
        ("SELECT * FROM remote...t", "tsql"),
        ("SELECT * FROM remote..dbo.t", "tsql"),
        ("SELECT * FROM remote.db..t", "tsql"),
        ("SELECT NEXT VALUE FOR dbo.seq", "tsql"),  # advances the sequence: a hidden write
        ("WAITFOR DELAY '00:00:05'", "tsql"),
        ("DECLARE @x INT", "tsql"),
        ("SET NOCOUNT ON", "tsql"),
        ("USE master", "tsql"),
        ("GRANT SELECT ON t TO u", "tsql"),
        ("BULK INSERT scratch.t FROM 'c:/x'", "tsql"),
        ("(SELECT 1)", "tsql"),
        ("VALUES (1)", "postgres"),
        ("", "tsql"),
        ("  -- only a comment", "tsql"),
        ("SELECT " + "(" * 3000 + "1" + ")" * 3000, "tsql"),
    ],
)
def test_read_rejects_hidden_writes_and_non_queries(sql: str, dialect: str) -> None:
    with pytest.raises(SqlRejected):
        check_statement(sql, Operation.READ, dataclasses.replace(CTX, dialect=dialect))


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT 1 /* x */; DROP TABLE etl.t",
        "SELECT 1; /* hidden */ DROP TABLE etl.t --",
        "SELECT 1\ngo\nSELECT 2",
        "SELECT 1\n  GO 5  \nSELECT 2",
        "SELECT 1\nGO -- next batch\nSELECT 2",
        "SELECT 1\nGO",
        "CREATE TABLE scratch.t (a INT); EXEC x",
    ],
)
def test_rejects_batches(sql: str) -> None:
    with pytest.raises(SqlRejected):
        check_statement(sql, Operation.SCRATCH_WRITE, CTX)


def test_single_trailing_semicolon_is_allowed() -> None:
    assert check_statement("SELECT 1;", Operation.READ, CTX) == "SELECT TOP 100 1"


def test_comments_are_dropped_so_they_cannot_smuggle_sql() -> None:
    # sqlglot rewrites line comments as block comments; never echo them back.
    for sql in ("SELECT 1 -- ; DROP TABLE x", "SELECT 1 -- */ DROP TABLE x"):
        assert check_statement(sql, Operation.READ, CTX) == "SELECT TOP 100 1"


def test_rejection_reason_is_a_plain_sentence() -> None:
    with pytest.raises(SqlRejected) as info:
        check_statement("SELEC FROM secret_table", Operation.READ, CTX)
    reason = info.value.reason
    assert str(info.value) == reason
    assert reason[0].isupper() and reason.endswith(".") and "secret_table" not in reason


# --- Row limit -------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("SELECT TOP 500 id FROM t", "SELECT TOP 100 id FROM t"),
        ("SELECT TOP 100 id FROM t", "SELECT TOP 100 id FROM t"),
        ("SELECT TOP 5 PERCENT id FROM t", "SELECT TOP 100 id FROM t"),
        ("SELECT TOP 5 WITH TIES id FROM t ORDER BY id", "SELECT TOP 100 id FROM t ORDER BY id"),
        ("SELECT TOP (@n) id FROM t", "SELECT TOP 100 id FROM t"),
        (
            "SELECT id FROM t ORDER BY id OFFSET 0 ROWS FETCH NEXT 5 ROWS ONLY",
            "SELECT id FROM t ORDER BY id OFFSET 0 ROWS FETCH NEXT 5 ROWS ONLY",
        ),
        (
            "SELECT id FROM t ORDER BY id OFFSET 0 ROWS FETCH NEXT 500 ROWS ONLY",
            "SELECT id FROM t ORDER BY id OFFSET 0 ROWS FETCH FIRST 100 ROWS ONLY",
        ),
        (
            "SELECT 1 AS x UNION SELECT 2",
            "SELECT TOP 100 * FROM (SELECT 1 AS x UNION SELECT 2) AS _l_0",
        ),
        (
            "WITH a AS (SELECT 1 AS x) SELECT x FROM a UNION ALL SELECT 2",
            "WITH a AS (SELECT 1 AS x) SELECT TOP 100 * FROM (SELECT x FROM a UNION ALL SELECT 2)"
            " AS _l_0",
        ),
    ],
)
def test_read_row_limit_never_exceeds_ctx_limit(sql: str, expected: str) -> None:
    assert check_statement(sql, Operation.READ, CTX) == expected


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("SELECT a FROM t", "SELECT a FROM t LIMIT 100"),
        ("SELECT a FROM t LIMIT 5", "SELECT a FROM t LIMIT 5"),
        ("SELECT a FROM t LIMIT 500 OFFSET 3", "SELECT a FROM t LIMIT 100 OFFSET 3"),
        ("SELECT a FROM t LIMIT -1", "SELECT a FROM t LIMIT 100"),
        ("SELECT 1 UNION SELECT 2", "SELECT 1 UNION SELECT 2 LIMIT 100"),
    ],
)
def test_sqlite_read_row_limit(sql: str, expected: str) -> None:
    assert check_statement(sql, Operation.READ, SQLITE) == expected


# --- Write targets ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "sql",
    [
        "DROP TABLE scratch.a, etl.b",
        "TRUNCATE TABLE etl.t",
        "DROP TABLE Other.scratch.t",
        "SELECT * INTO ETL_STUDIO..t FROM x",
        "DROP VIEW scratch.v",
        "CREATE VIEW scratch.v AS SELECT 1 AS a",
        "CREATE PROCEDURE scratch.p AS SELECT 1",
        "UPDATE scratch.t SET a = 1",
        "DELETE FROM scratch.t",
        "ALTER TABLE scratch.t ADD b INT",
        "MERGE scratch.t AS t USING scratch.s AS s ON t.id = s.id WHEN MATCHED THEN DELETE;",
        "SELECT 1",
        "INSERT INTO scratch.t SELECT * FROM a.b.c.d",
        "INSERT INTO scratch.t SELECT * FROM OPENQUERY(srv, 'select 1')",
        "INSERT INTO scratch.t SELECT * FROM remote...t",
        "CREATE TEMPORARY TABLE scratch.t (a INT)",
        "CREATE TABLE #scratch.t (a INT)",
        "SELECT * INTO ##scratch.t FROM x",
    ],
)
def test_scratch_write_rejects(sql: str) -> None:
    with pytest.raises(SqlRejected):
        check_statement(sql, Operation.SCRATCH_WRITE, CTX)


@pytest.mark.parametrize(
    "sql",
    [
        "TRUNCATE TABLE scratch.t",
        "DROP TABLE IF EXISTS [Scratch].[Order Lines]",
        "CREATE TABLE scratch.t AS SELECT 1 AS a",
        "INSERT INTO scratch.t (a) SELECT id FROM etl.orders",
        "SELECT * INTO etl_studio.SCRATCH.t FROM ETL_STUDIO.fixture.orders",
    ],
)
def test_scratch_write_allows_more_shapes(sql: str) -> None:
    check_statement(sql, Operation.SCRATCH_WRITE, CTX)


def test_scratch_write_three_part_target_needs_target_database() -> None:
    ctx = dataclasses.replace(CTX, target_database=None)
    with pytest.raises(SqlRejected):
        check_statement("DROP TABLE ETL_STUDIO.scratch.t", Operation.SCRATCH_WRITE, ctx)


def test_scratch_write_returns_normalised_sql_without_limit() -> None:
    out = check_statement("select * into scratch.t from fixture.o", Operation.SCRATCH_WRITE, CTX)
    assert out == "SELECT * INTO scratch.t FROM fixture.o"


def test_sqlite_scratch_write() -> None:
    out = check_statement("CREATE TABLE scratch.t (a INT)", Operation.SCRATCH_WRITE, SQLITE)
    assert out == "CREATE TABLE scratch.t (a INTEGER)"


def test_deploy_checks_every_target_case_insensitively() -> None:
    ctx = dataclasses.replace(CTX, approved_objects=frozenset({"etl.fct_revenue"}))
    check_statement("SELECT * INTO [ETL].[Fct_Revenue] FROM scratch.s", Operation.DEPLOY, ctx)
    check_statement("DROP TABLE ETL_STUDIO.etl.fct_revenue", Operation.DEPLOY, ctx)
    for sql in (
        "DROP TABLE etl.fct_revenue, etl.other",
        "DROP TABLE OtherDb.etl.fct_revenue",
        "UPDATE etl.fct_revenue SET a = 1",
        "DELETE FROM etl.fct_revenue",
    ):
        with pytest.raises(SqlRejected):
            check_statement(sql, Operation.DEPLOY, ctx)


# --- quote_ident ------------------------------------------------------------------------------


def test_quote_ident_other_dialects_escape_quotes() -> None:
    assert quote_ident('a"b', "postgres") == '"a""b"'
    assert quote_ident("Order Lines", "sqlite") == '"Order Lines"'


@pytest.mark.parametrize("name", ["", "a\x00b"])
def test_quote_ident_rejects_empty_and_nul(name: str) -> None:
    with pytest.raises(ValueError):
        quote_ident(name, "tsql")
