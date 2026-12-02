"""SQL guard: the gate in front of every statement the app runs against a target database.

Python 3.12. Parses with sqlglot, allows a per-operation set of root statements, walks the whole
tree for anything forbidden, and returns SQL re-rendered from the checked tree (never the raw
input), so what runs is what was checked.
"""

import hashlib
import re
from dataclasses import dataclass
from enum import StrEnum

import sqlglot
from sqlglot import exp
from sqlglot.errors import ErrorLevel


class Operation(StrEnum):
    READ = "read"
    SCRATCH_WRITE = "scratch_write"
    DEPLOY = "deploy"


@dataclass(frozen=True)
class GuardContext:
    dialect: str
    target_schema: str
    scratch_schema: str
    target_database: str | None = None
    approved_objects: frozenset[str] = frozenset()  # lower-case "schema.name"
    row_limit: int = 1000


class SqlRejected(Exception):
    """The statement is not allowed; `reason` is a user-facing sentence (no SQL echoed)."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


# A line holding only GO (optional repeat count / trailing comment) is an SSMS batch separator.
# A GO line inside a string literal is rejected too: a false positive, but it fails closed.
_GO_LINE = re.compile(r"^\s*GO(?:\s+\d+)?\s*(?:--.*)?$", re.IGNORECASE | re.MULTILINE)

# Statement nodes that may never appear below the (separately allowlisted) root. exp.Drop and
# exp.TruncateTable are listed explicitly because sqlglot does not file them under DDL.
_NESTED_FORBIDDEN = (
    exp.DML,
    exp.DDL,
    exp.Drop,
    exp.TruncateTable,
    exp.Alter,
    exp.Command,  # sqlglot's fallback for syntax it does not model
    exp.Execute,
    exp.Declare,
    exp.Use,
    exp.Set,
    exp.Transaction,
    exp.Commit,
    exp.Rollback,
    exp.Grant,
    exp.Revoke,
    exp.LoadData,
    exp.Attach,
    exp.Detach,
    exp.Pragma,
    exp.Kill,
    exp.NextValueFor,  # advances a sequence, so not a pure read
)

# Functions that reach outside the connected database.
_REMOTE_FUNCS = frozenset({"OPENROWSET", "OPENQUERY", "OPENDATASOURCE"})

_WRITE_KINDS = (
    "Only SELECT ... INTO, CREATE TABLE, DROP TABLE, INSERT and TRUNCATE TABLE are allowed."
)


def check_statement(sql: str, operation: Operation, ctx: GuardContext) -> str:
    """Return the SQL to execute (normalised, row-limited for READ) or raise SqlRejected."""
    tree = _parse_one(sql, ctx.dialect)
    _validate(tree, operation, ctx)
    if operation is Operation.READ and isinstance(tree, exp.Query):  # _validate ensures Query
        tree = _apply_row_limit(tree, ctx.row_limit)
    out = _render(tree, ctx.dialect)
    # Defence in depth: the rendered text is what runs, so it must pass the guard on its own.
    _validate(_parse_one(out, ctx.dialect), operation, ctx)
    return out


def quote_ident(name: str, dialect: str) -> str:
    """Quote one identifier for `dialect`, escaping any embedded quote characters."""
    if not name or "\x00" in name:
        raise ValueError("Identifier must be non-empty and must not contain NUL characters.")
    if dialect == "tsql":
        return "[" + name.replace("]", "]]") + "]"
    return exp.to_identifier(name, quoted=True).sql(dialect=dialect)


def sql_hash(sql: str) -> str:
    """sha256 hex digest of the SQL text exactly as given."""
    return hashlib.sha256(sql.encode("utf-8")).hexdigest()


def _parse_one(sql: str, dialect: str) -> exp.Expr:
    if _GO_LINE.search(sql):
        raise SqlRejected("Batch separators (GO) are not allowed; send one statement at a time.")
    try:
        trees = [t for t in sqlglot.parse(sql, read=dialect) if t is not None]
    except Exception:  # fail closed on any parser failure, incl. RecursionError on deep nesting
        # `from None`: the parser's message quotes the SQL; never leak it.
        raise SqlRejected("The SQL could not be parsed; check the syntax and try again.") from None
    if len(trees) != 1:
        raise SqlRejected("Exactly one SQL statement is allowed per request.")
    return trees[0]


def _validate(tree: exp.Expr, operation: Operation, ctx: GuardContext) -> None:
    if operation is Operation.READ:
        if not isinstance(tree, exp.Select | exp.SetOperation):
            raise SqlRejected(
                "Only SELECT queries (with CTEs and UNION, INTERSECT or EXCEPT) are allowed here."
            )
        targets: list[exp.Expr] = []
        own_into = None
    else:
        targets = _write_targets(tree)
        own_into = tree.args.get("into") if isinstance(tree, exp.Select) else None

    for node in tree.walk():
        if node is not tree and isinstance(node, _NESTED_FORBIDDEN):
            raise SqlRejected("Statements nested inside another statement are not allowed.")
        if isinstance(node, exp.Into) and node is not own_into:
            raise SqlRejected("SELECT ... INTO is only allowed as the whole statement in a write.")
        if isinstance(node, exp.Func) and _func_name(node) in _REMOTE_FUNCS:
            raise SqlRejected("OPENROWSET, OPENQUERY and OPENDATASOURCE are not allowed.")
        # sqlglot nests a 4th+ part as a Dot in `this`, and drops empty parts (remote...t) from
        # .parts, so the Dot check is what catches defaulted linked-server names.
        if isinstance(node, exp.Table) and (isinstance(node.this, exp.Dot) or len(node.parts) > 3):
            raise SqlRejected("Table names may have at most three parts (database.schema.table).")

    for target in targets:
        _check_target(target, operation, ctx)


def _func_name(node: exp.Func) -> str:
    return (node.name if isinstance(node, exp.Anonymous) else node.sql_name()).upper()


def _write_targets(tree: exp.Expr) -> list[exp.Expr]:
    """The tables a permitted write statement writes to; rejects any other root statement."""
    kind = str(tree.args.get("kind") or "").upper()
    if isinstance(tree, exp.Create) and tree.find(exp.TemporaryProperty):
        raise SqlRejected("Writes to temporary tables are not allowed.")
    if isinstance(tree, exp.Select) and isinstance(into := tree.args.get("into"), exp.Into):
        found = [into.this]
    elif isinstance(tree, exp.Create) and kind == "TABLE":
        found = [tree.this]
    elif isinstance(tree, exp.Drop) and kind == "TABLE":
        found = list(tree.args.get("tables") or [tree.this])
    elif isinstance(tree, exp.Insert):
        found = [tree.this]
    elif isinstance(tree, exp.TruncateTable):
        found = list(tree.expressions)
    else:
        raise SqlRejected(_WRITE_KINDS)
    # CREATE TABLE t (cols) / INSERT INTO t (cols) wrap the table in a Schema node.
    return [t.this if isinstance(t, exp.Schema) else t for t in found]


def _check_target(target: exp.Expr, operation: Operation, ctx: GuardContext) -> None:
    if not (isinstance(target, exp.Table) and isinstance(target.this, exp.Identifier)):
        raise SqlRejected("Writes must target a plain table name.")
    # #x / ##x mark an identifier temporary; e.g. #scratch.t parses with schema "scratch".
    if any(p.args.get("temporary") or p.args.get("global_") for p in target.parts):
        raise SqlRejected("Writes to temporary tables are not allowed.")
    if not target.db:
        raise SqlRejected("Write targets must be schema-qualified, such as scratch.my_table.")
    if target.catalog and (
        ctx.target_database is None or target.catalog.lower() != ctx.target_database.lower()
    ):
        raise SqlRejected("Writes are only allowed in the target database.")
    if operation is Operation.SCRATCH_WRITE and target.db.lower() != ctx.scratch_schema.lower():
        raise SqlRejected(f"Writes are only allowed in the {ctx.scratch_schema} schema here.")
    if (
        operation is Operation.DEPLOY
        and f"{target.db}.{target.name}".lower() not in ctx.approved_objects
    ):
        raise SqlRejected("Deploy can only write to objects approved for this version.")


def _apply_row_limit(tree: exp.Query, row_limit: int) -> exp.Query:
    """Keep an existing plain limit no larger than row_limit; otherwise set row_limit."""
    existing = _plain_limit(tree.args.get("limit"))
    if existing is not None and existing <= row_limit:
        return tree
    # On a set operation sqlglot bounds the final result (tsql wraps it in a subquery).
    return tree.limit(row_limit)


def _plain_limit(limit: object) -> int | None:
    """Integer row count of TOP/LIMIT/FETCH, or None if absent or not a plain count."""
    if isinstance(limit, exp.Limit):
        count = limit.expression
    elif isinstance(limit, exp.Fetch):
        count = limit.args.get("count")
    else:
        return None
    options = limit.args.get("limit_options")
    if options is not None and (options.args.get("percent") or options.args.get("with_ties")):
        return None  # PERCENT / WITH TIES can return more than the count
    if isinstance(count, exp.Literal) and count.is_int:
        return int(count.name)
    return None


def _render(tree: exp.Expr, dialect: str) -> str:
    try:
        # comments=False: sqlglot rewrites `--` comments as /* */, so never echo them back.
        return tree.sql(dialect=dialect, comments=False, unsupported_level=ErrorLevel.RAISE)
    except Exception:
        raise SqlRejected(
            "This statement cannot be expressed safely in the target SQL dialect."
        ) from None
