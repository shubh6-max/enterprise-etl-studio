import dataclasses
import hashlib
import logging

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

# Fragments of SqlRejected.reason, so each security test pins the rule that fired.
ROOT_READ = "Only SELECT queries"
ROOT_WRITE = "Only SELECT ... INTO, CREATE TABLE"
NESTED = "nested inside another statement"
INTO = "SELECT ... INTO is only allowed"
REMOTE = "OPENROWSET, OPENQUERY and OPENDATASOURCE"
PARTS = "at most three parts"
PARSE = "could not be parsed"
ONE = "Exactly one SQL statement"
GO = "Batch separators (GO)"
SCRATCH = "only allowed in the scratch schema"
DATABASE = "only allowed in the target database"
UNAPPROVED = "approved for this version"
TEMP = "temporary tables"
QUALIFIED = "schema-qualified"


def rejected(sql: str, operation: Operation | str, ctx: GuardContext, fragment: str) -> None:
    with pytest.raises(SqlRejected) as info:
        check_statement(sql, operation, ctx)
    assert fragment in info.value.reason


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
# Cases rejected only because sqlglot cannot parse them have a parseable sibling hitting the rule.


@pytest.mark.parametrize(
    ("sql", "dialect", "fragment"),
    [
        ("WITH x AS (DELETE FROM t RETURNING *) SELECT * FROM x", "postgres", NESTED),
        ("WITH x AS (INSERT INTO t VALUES (1) RETURNING *) SELECT * FROM x", "postgres", NESTED),
        ("SELECT * FROM (SELECT * INTO scratch.x FROM t) AS q", "tsql", INTO),
        ("SELECT * INTO scratch.t FROM x UNION SELECT * FROM y", "tsql", INTO),
        ("WITH c AS (SELECT * INTO scratch.x FROM t) SELECT * FROM c", "tsql", INTO),
        ("SELECT * INTO scratch.copy FROM fixture.orders", "tsql", INTO),
        ("INSERT INTO etl.t VALUES (1)", "tsql", ROOT_READ),
        ("MERGE etl.t USING s ON t.id = s.id WHEN MATCHED THEN DELETE;", "tsql", ROOT_READ),
        ("TRUNCATE TABLE etl.t", "tsql", ROOT_READ),
        ("exec sp_who", "tsql", ROOT_READ),
        ("EXECUTE sp_who", "tsql", ROOT_READ),
        ("EXEC('DROP TABLE etl.t')", "tsql", ROOT_READ),
        ("CREATE LOGIN evil WITH PASSWORD = 'x'", "tsql", ROOT_READ),  # sqlglot Command
        ("SELECT * FROM openquery(srv, 'select 1')", "tsql", REMOTE),
        ("SELECT * FROM OPENROWSET('SQLNCLI', 'Server=x;', 'SELECT 1') AS f", "tsql", REMOTE),
        ("SELECT * FROM OPENROWSET(BULK 'C:/x.csv', SINGLE_CLOB) AS f", "tsql", PARSE),
        ("SELECT [OpenRowSet](1)", "tsql", REMOTE),
        ("SELECT * FROM master.dbo.openrowset('a', 'b', 'c')", "tsql", REMOTE),
        ("SELECT * FROM OPENDATASOURCE('SQLNCLI', 'Data Source=x').db.dbo.t", "tsql", PARTS),
        ("SELECT * FROM remote.db.dbo.t", "tsql", PARTS),
        ("SELECT * FROM a.b.c.d.e", "tsql", PARTS),
        # Four-part linked-server names with defaulted parts; sqlglot drops empty parts.
        ("SELECT * FROM remote...t", "tsql", PARTS),
        ("SELECT * FROM remote..dbo.t", "tsql", PARTS),
        ("SELECT * FROM remote.db..t", "tsql", PARTS),
        ("SELECT * FROM t WHERE a IN (SELECT a FROM srv.db.dbo.u)", "tsql", PARTS),
        ("SELECT NEXT VALUE FOR dbo.seq", "tsql", NESTED),  # advances the sequence
        ("WAITFOR DELAY '00:00:05'", "tsql", PARSE),
        ("DECLARE @x INT", "tsql", ROOT_READ),
        ("SET NOCOUNT ON", "tsql", ROOT_READ),
        ("USE master", "tsql", ROOT_READ),
        ("GRANT SELECT ON t TO u", "tsql", ROOT_READ),
        ("BULK INSERT scratch.t FROM 'c:/x'", "tsql", PARSE),
        ("(SELECT 1)", "tsql", ROOT_READ),
        ("VALUES (1)", "postgres", ROOT_READ),
        ("", "tsql", ONE),
        ("  -- only a comment", "tsql", ONE),
        ("SELECT " + "(" * 3000 + "1" + ")" * 3000, "tsql", PARSE),
    ],
)
def test_read_rejects_hidden_writes_and_non_queries(sql: str, dialect: str, fragment: str) -> None:
    rejected(sql, Operation.READ, dataclasses.replace(CTX, dialect=dialect), fragment)


@pytest.mark.parametrize(
    ("sql", "fragment"),
    [
        ("SELECT 1; DROP TABLE etl.t", ONE),
        ("SELECT 1 /* x */; DROP TABLE etl.t", ONE),
        ("SELECT 1; /* hidden */ DROP TABLE etl.t --", ONE),
        ("CREATE TABLE scratch.t (a INT); EXEC x", ONE),
        ("SELECT 1\nGO\nSELECT 2", GO),
        ("SELECT 1\ngo\nSELECT 2", GO),
        ("SELECT 1\r\nGO\r\nSELECT 2", GO),
        ("SELECT 1\n  GO 5  \nSELECT 2", GO),
        ("SELECT 1\nGO -- next batch\nSELECT 2", GO),
        ("SELECT 1\nGO", GO),
    ],
)
def test_rejects_batches(sql: str, fragment: str) -> None:
    rejected(sql, Operation.SCRATCH_WRITE, CTX, fragment)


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


def test_sqlglot_never_logs_the_sql(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.DEBUG)
    # sqlglot's Command fallback logs the full input at WARNING.
    with pytest.raises(SqlRejected):
        check_statement(
            "CREATE LOGIN evil WITH PASSWORD = 'Hunter2!secret'", Operation.SCRATCH_WRITE, CTX
        )
    assert not [r for r in caplog.records if r.name.startswith("sqlglot")]
    assert "Hunter2" not in caplog.text


class _RootSpy(logging.Handler):
    """Collects every record that reaches the root logger."""

    def __init__(self) -> None:
        super().__init__(logging.DEBUG)
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)


def test_sqlglot_stays_silent_even_if_its_level_is_lowered(
    capsys: pytest.CaptureFixture[str],
) -> None:
    # Not caplog: pytest also attaches its handlers to non-propagating loggers, which would
    # capture the record directly. A handler on the root logger sees only what propagates.
    sqlglot_log = logging.getLogger("sqlglot")
    root = logging.getLogger()
    spy = _RootSpy()
    saved_level = sqlglot_log.level
    root.addHandler(spy)
    sqlglot_log.setLevel(logging.DEBUG)  # what a later logging setup might do
    try:
        with pytest.raises(SqlRejected):
            check_statement(
                "CREATE LOGIN evil WITH PASSWORD = 'Hunter2!secret'", Operation.SCRATCH_WRITE, CTX
            )
    finally:
        sqlglot_log.setLevel(saved_level)
        root.removeHandler(spy)
    assert not spy.records
    captured = capsys.readouterr()
    assert "Hunter2" not in captured.out + captured.err
    # Without a handler of its own, Python's last-resort handler would print WARNING+ to stderr.
    assert not sqlglot_log.propagate
    assert any(isinstance(h, logging.NullHandler) for h in sqlglot_log.handlers)


# --- Operation values ------------------------------------------------------------------------


@pytest.mark.parametrize("op", ["read", "scratch_write", "deploy"])
def test_plain_string_operations_behave_like_enum_members(op: str) -> None:
    for sql in ("DROP TABLE etl.important", "SELECT * INTO dbo.x FROM etl.y", "SELECT 1"):
        try:
            expected = check_statement(sql, Operation(op), CTX)
        except SqlRejected as exc:
            rejected(sql, op, CTX, exc.reason)
        else:
            assert check_statement(sql, op, CTX) == expected


def test_string_operations_do_not_fail_open() -> None:
    rejected("DROP TABLE etl.important", "read", CTX, ROOT_READ)
    rejected("DROP TABLE etl.important", "scratch_write", CTX, SCRATCH)
    rejected("DROP TABLE etl.important", "deploy", CTX, UNAPPROVED)


def test_unknown_operation_is_rejected() -> None:
    with pytest.raises(ValueError):
        check_statement("SELECT 1", "bogus", CTX)


# --- Context validation ----------------------------------------------------------------------


@pytest.mark.parametrize(
    "changes",
    [
        {"row_limit": 0},
        {"row_limit": -1},
        {"row_limit": 10**12},
        {"scratch_schema": ""},
        {"scratch_schema": "  "},
        {"target_schema": ""},
    ],
)
def test_guard_context_rejects_bad_values(changes: dict[str, object]) -> None:
    with pytest.raises(ValueError):
        dataclasses.replace(CTX, **changes)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "changes",
    [
        {"scratch_schema": "etl"},  # same as target_schema
        {"scratch_schema": "ETL"},  # differs only by ASCII case
        {"target_schema": "SCRATCH"},
        {"row_limit": True},
        {"row_limit": False},
        {"target_schema": None},
        {"scratch_schema": 5},
        {"target_schema": b"etl"},
    ],
)
def test_guard_context_rejects_hardened_values(changes: dict[str, object]) -> None:
    with pytest.raises(ValueError):
        dataclasses.replace(CTX, **changes)  # type: ignore[arg-type]


def test_guard_context_schemas_that_only_look_alike_are_distinct() -> None:
    # The guard folds ASCII only, so the Kelvin sign is not "k"; these really are two schemas.
    dataclasses.replace(CTX, target_schema="etl_k", scratch_schema="etl_" + chr(0x212A))


def test_guard_context_row_limit_bounds_are_inclusive() -> None:
    dataclasses.replace(CTX, row_limit=1)
    dataclasses.replace(CTX, row_limit=1_000_000)


# --- Rendering fidelity ----------------------------------------------------------------------


def test_function_name_case_is_preserved() -> None:
    assert (
        check_statement("SELECT * FROM fn_my_tvf(1)", Operation.READ, CTX)
        == "SELECT TOP 100 * FROM fn_my_tvf(1)"
    )
    assert check_statement("SELECT [a](1)", Operation.READ, CTX) == "SELECT TOP 100 [a](1)"


def test_insert_default_values_is_rejected_not_mangled() -> None:
    # sqlglot renders it as a bare "INSERT INTO scratch.t".
    rejected("INSERT INTO scratch.t DEFAULT VALUES", Operation.SCRATCH_WRITE, CTX, "DEFAULT VALUES")


def test_union_ordered_by_qualified_column_is_rejected() -> None:
    # Wrapping the UNION for TOP would leave x.a unbound in the outer ORDER BY.
    rejected(
        "SELECT x.a FROM x UNION SELECT y.a FROM y ORDER BY x.a",
        Operation.READ,
        CTX,
        "output column names or positions",
    )
    assert (
        check_statement("SELECT x.a FROM x UNION SELECT y.a FROM y ORDER BY a", Operation.READ, CTX)
        == "SELECT TOP 100 * FROM (SELECT x.a FROM x UNION SELECT y.a FROM y) AS _l_0 ORDER BY a"
    )


def _rewrite(sql: str, reason: str) -> object:
    return pytest.param(sql, marks=pytest.mark.xfail(strict=True, reason=reason))


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT o.id, c.name FROM sales.orders AS o INNER JOIN sales.customers AS c"
        " ON o.customer_id = c.id",
        "SELECT o.id FROM sales.orders AS o LEFT JOIN sales.returns AS r ON r.order_id = o.id"
        " WHERE r.id IS NULL",
        "SELECT region, SUM(amount) AS total FROM sales.orders GROUP BY region"
        " HAVING SUM(amount) > 1000",
        "SELECT id, ROW_NUMBER() OVER (PARTITION BY region ORDER BY amount DESC) AS rn"
        " FROM sales.orders",
        "SELECT id, SUM(amount) OVER (ORDER BY order_date ROWS BETWEEN UNBOUNDED PRECEDING"
        " AND CURRENT ROW) AS running FROM sales.orders",
        "SELECT id, CASE WHEN amount > 100 THEN 'big' WHEN amount > 10 THEN 'mid' ELSE 'small'"
        " END AS band FROM sales.orders",
        "SELECT CAST(order_date AS DATE) AS d, CONVERT(VARCHAR(10), order_date, 120) AS s"
        " FROM sales.orders",
        "SELECT DATEADD(DAY, 7, order_date) AS due FROM sales.orders",
        "SELECT ISNULL(discount, 0) AS discount, COALESCE(note, '') AS note FROM sales.orders",
        "SELECT UPPER(name) AS u, LTRIM(RTRIM(name)) AS t, SUBSTRING(name, 1, 3) AS p,"
        " LEN(name) AS l FROM sales.customers",
        "SELECT REPLACE(name, '-', ' ') AS n, CHARINDEX('x', name) AS pos, LEFT(name, 2) AS l2"
        " FROM sales.customers",
        "SELECT TOP 10 id, amount FROM sales.orders ORDER BY amount DESC",
        "SELECT id FROM sales.orders ORDER BY id OFFSET 20 ROWS FETCH NEXT 50 ROWS ONLY",
        "SELECT [Order Id], [Customer Name] FROM [Sales Data].[Order Lines] AS ol",
        "SELECT COUNT(DISTINCT customer_id) AS customers FROM sales.orders",
        "SELECT id FROM sales.orders WHERE EXISTS(SELECT 1 FROM sales.returns AS r"
        " WHERE r.order_id = sales.orders.id)",
        "SELECT id FROM sales.orders WHERE region IN ('EU', 'US') AND amount BETWEEN 10 AND 20",
        "SELECT name FROM sales.customers WHERE name LIKE N'%\u00e9%'",
        "SELECT * FROM dbo.fn_my_tvf(1) AS f",
        "SELECT IIF(amount > 0, 'pos', 'neg') AS sign FROM sales.orders",
        _rewrite(
            "SELECT DATEDIFF(DAY, order_date, ship_date) AS lag_days FROM sales.orders",
            "sqlglot wraps DATEDIFF arguments in CAST(... AS DATETIME2)",
        ),
        _rewrite(
            "SELECT EOMONTH(order_date) AS m FROM sales.orders",
            "sqlglot wraps the EOMONTH argument in CAST(... AS DATE)",
        ),
        _rewrite(
            "WITH recent AS (SELECT id, amount FROM sales.orders) SELECT COUNT(*) AS n FROM recent",
            "sqlglot adds explicit aliases (id AS id) inside CTEs and derived tables",
        ),
        _rewrite(
            "SELECT TRY_CAST(code AS INT) AS c FROM sales.orders",
            "sqlglot renders INT as INTEGER (a T-SQL synonym)",
        ),
        _rewrite(
            "SELECT SUSER_SNAME() AS who",
            "sqlglot renders SUSER_SNAME() as CURRENT_USER(), which T-SQL rejects",
        ),
    ],
)
def test_common_tsql_reads_round_trip(sql: str) -> None:
    out = check_statement(sql, Operation.READ, CTX)
    assert out.replace("TOP 100 ", "", 1) == sql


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
    ("sql", "fragment"),
    [
        ("SELECT * INTO etl.stg_orders FROM fixture.orders", SCRATCH),
        ("DROP TABLE scratch.a, etl.b", SCRATCH),
        ("DROP TABLE IF EXISTS scratch.a, etl.b", SCRATCH),
        ("TRUNCATE TABLE scratch.a, etl.b", SCRATCH),
        ("TRUNCATE TABLE etl.t", SCRATCH),
        ("INSERT INTO [scratch ].t SELECT 1", SCRATCH),
        ("INSERT INTO \u017fcratch.t SELECT 1", SCRATCH),  # long s look-alike
        ("DROP TABLE Other.scratch.t", DATABASE),
        ("DROP TABLE OtherDb.scratch.t", DATABASE),
        ("SELECT * INTO ETL_STUDIO..t FROM x", QUALIFIED),
        ("CREATE TABLE t (a INT)", QUALIFIED),
        ("DROP VIEW scratch.v", ROOT_WRITE),
        ("CREATE VIEW scratch.v AS SELECT 1 AS a", ROOT_WRITE),
        ("CREATE PROCEDURE scratch.p AS SELECT 1", ROOT_WRITE),
        ("UPDATE scratch.t SET a = 1", ROOT_WRITE),
        ("DELETE FROM scratch.t", ROOT_WRITE),
        ("ALTER TABLE scratch.t ADD b INT", ROOT_WRITE),
        (
            "MERGE scratch.t AS t USING scratch.s AS s ON t.id = s.id WHEN MATCHED THEN DELETE;",
            ROOT_WRITE,
        ),
        ("EXEC sp_who", ROOT_WRITE),
        ("SELECT 1", ROOT_WRITE),
        ("SELECT * INTO scratch.t FROM x UNION SELECT * FROM y", ROOT_WRITE),
        ("INSERT INTO scratch.t SELECT * FROM a.b.c.d", PARTS),
        ("INSERT INTO scratch.t SELECT * FROM remote...t", PARTS),
        ("INSERT INTO scratch.t SELECT * FROM OPENQUERY(srv, 'select 1')", REMOTE),
        ("CREATE TABLE scratch.t (a INT DEFAULT (OPENQUERY(s, 'x')))", REMOTE),
        ("INSERT INTO scratch.t SELECT * INTO etl.y FROM z", INTO),  # sibling of OUTPUT INTO
        ("INSERT INTO scratch.t OUTPUT inserted.a INTO etl.x SELECT 1", PARSE),
        ("INSERT INTO scratch.t EXEC sp_who", PARSE),
        ("CREATE TABLE scratch.t (a INT DEFAULT (NEXT VALUE FOR etl.seq))", NESTED),
        ("CREATE TEMPORARY TABLE scratch.t (a INT)", TEMP),
        ("CREATE TABLE #scratch.t (a INT)", TEMP),
        ("SELECT * INTO ##scratch.t FROM x", TEMP),
        # Foreign keys must not reach outside the write scope.
        ("CREATE TABLE scratch.t (a INT REFERENCES etl.x(id) ON DELETE CASCADE)", SCRATCH),
        (
            "CREATE TABLE scratch.t (a INT, CONSTRAINT fk FOREIGN KEY (a) REFERENCES etl.x(id))",
            SCRATCH,
        ),
        ("CREATE TABLE scratch.t (a INT REFERENCES x(id))", QUALIFIED),
    ],
)
def test_scratch_write_rejects(sql: str, fragment: str) -> None:
    rejected(sql, Operation.SCRATCH_WRITE, CTX, fragment)


@pytest.mark.parametrize(
    "sql",
    [
        "TRUNCATE TABLE scratch.t",
        "DROP TABLE IF EXISTS [Scratch].[Order Lines]",
        "CREATE TABLE scratch.t AS SELECT 1 AS a",
        "INSERT INTO scratch.t (a) SELECT id FROM etl.orders",
        "SELECT * INTO etl_studio.SCRATCH.t FROM ETL_STUDIO.fixture.orders",
        "CREATE TABLE scratch.t (a INT REFERENCES scratch.p(id))",
    ],
)
def test_scratch_write_allows_more_shapes(sql: str) -> None:
    check_statement(sql, Operation.SCRATCH_WRITE, CTX)


def test_scratch_write_three_part_target_needs_target_database() -> None:
    ctx = dataclasses.replace(CTX, target_database=None)
    rejected("DROP TABLE ETL_STUDIO.scratch.t", Operation.SCRATCH_WRITE, ctx, DATABASE)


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
    for sql, fragment in (
        ("DROP TABLE etl.fct_revenue, etl.other", UNAPPROVED),
        ("DROP TABLE etl.other", UNAPPROVED),
        ("DROP TABLE OtherDb.etl.fct_revenue", DATABASE),
        ("UPDATE etl.fct_revenue SET a = 1", ROOT_WRITE),
        ("DELETE FROM etl.fct_revenue", ROOT_WRITE),
    ):
        rejected(sql, Operation.DEPLOY, ctx, fragment)
    rejected("DROP TABLE etl.fct_revenue", Operation.DEPLOY, CTX, UNAPPROVED)


def test_deploy_rejects_unicode_look_alikes() -> None:
    ctx = dataclasses.replace(CTX, approved_objects=frozenset({"etl.kpi"}))
    check_statement("SELECT * INTO etl.KPI FROM scratch.s", Operation.DEPLOY, ctx)
    # "\u212a" is the Kelvin sign; str.lower() folds it to "k".
    rejected("SELECT * INTO etl.\u212api FROM scratch.s", Operation.DEPLOY, ctx, UNAPPROVED)


def test_deploy_foreign_keys_must_reference_approved_objects() -> None:
    ctx = dataclasses.replace(CTX, approved_objects=frozenset({"etl.fct", "etl.dim"}))
    check_statement("CREATE TABLE etl.fct (a INT REFERENCES etl.dim(id))", Operation.DEPLOY, ctx)
    rejected(
        "CREATE TABLE etl.fct (a INT REFERENCES etl.other(id))", Operation.DEPLOY, ctx, UNAPPROVED
    )


# --- quote_ident ------------------------------------------------------------------------------


def test_quote_ident_other_dialects_escape_quotes() -> None:
    assert quote_ident('a"b', "postgres") == '"a""b"'
    assert quote_ident("Order Lines", "sqlite") == '"Order Lines"'


@pytest.mark.parametrize("name", ["", "a\x00b"])
def test_quote_ident_rejects_empty_and_nul(name: str) -> None:
    with pytest.raises(ValueError):
        quote_ident(name, "tsql")
