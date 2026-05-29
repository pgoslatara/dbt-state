from __future__ import annotations

import datetime
import humanize
import time
import typing as t


if t.TYPE_CHECKING:
    from sqlglot.expressions import (
        Create as CreateStatement,
        Expression as SqlglotExpression,
    )


def str_to_bool(s: str | None) -> bool:
    """
    Convert a string to a boolean. distutils is being deprecated and it is recommended to implement your own version:
    https://peps.python.org/pep-0632/

    Unlike distutils, this actually returns a bool and never raises. If a value cannot be determined to be true
    then false is returned.
    """
    if not s:
        return False
    return s.lower() in ("true", "1", "t", "y", "yes", "on")


def current_epoch_millis() -> int:
    """Return the current time in milliseconds since Unix epoch."""
    return time.time_ns() // 1_000_000


def extract_select_from_ctas(create: CreateStatement) -> SqlglotExpression:
    """Extract the SELECT statement from a CREATE TABLE / VIEW AS statement.

    Args:
        create: The CTAS statement.

    Returns:
        The extracted SELECT statement.
    """
    from sqlglot import exp

    if not isinstance(create.expression, (exp.Subquery, exp.Select)):
        raise ValueError(
            "Invalid CREATE statement. Only CREATE ... AS SELECT statements are supported"
        )
    query = create.expression
    return unwrap_subquery(query)


def unwrap_subquery(query: SqlglotExpression) -> SqlglotExpression:
    """Unwrap a query wrapped in one or more parenthesized subquery layers.

    Strips outer ``exp.Subquery`` wrappers that act purely as parentheses
    (i.e. ``is_wrapper`` is ``True``) and returns the inner expression.
    If the expression is not a wrapping subquery it is returned unchanged.

    Args:
        query: The expression to unwrap.

    Returns:
        The innermost non-wrapper expression.
    """
    from sqlglot import exp

    while isinstance(query, exp.Subquery) and query.is_wrapper:
        query = query.this
    return query


def extract_fqn_parts(fqn: str, dialect: str) -> t.Tuple[str, str, str]:
    """
    Given a fully-qualified table name string, eg:

     - "CATALOG"."SCHEMA"."TABLE"
     - catalog.schema."TABLE"
     - catalog."schema"."table"

    break it into its constituent parts (catalog, schema, table).

    If the input string is not fully qualified (i.e doesn't contain 3 parts), an error will be raised.

    Args:
        fqn: Fully-qualified table name string
        dialect: Which SQLGlot dialect to use to interpret the fqn

    Returns:
        A 3-tuple containing the catalog, schema and table name extracted from input fqn.

        Note that if the input part was quoted, the quotes are preserved on the output part
        to prevent a call to normalize_identifiers() from incorrectly changing it
    """
    from sqlglot import exp

    parsed = exp.to_table(fqn, dialect=dialect)

    # we need the underlying exp.Identifier objects to preserve quotes
    catalog, schema, name = (
        parsed.args.get("catalog"),
        parsed.args.get("db"),
        parsed.args.get("this"),
    )

    if not catalog or not schema or not name:
        raise ValueError(f"The supplied fqn: '{fqn}' is not fully qualified")

    if not isinstance(catalog, exp.Expression):
        raise ValueError(f"Expecting SQLGlot expression for catalog, got: {catalog}")

    if not isinstance(schema, exp.Expression):
        raise ValueError(f"Expecting SQLGlot expression for schema, got: {schema}")

    if not isinstance(name, exp.Expression):
        raise ValueError(f"Expecting SQLGlot expression for name, got: {name}")

    return catalog.sql(dialect=dialect), schema.sql(dialect=dialect), name.sql(dialect=dialect)


def format_as_localtime(dt: datetime.datetime) -> str:
    local_dt = dt.astimezone()  # convert to localtime
    return local_dt.strftime("%Y-%m-%d %H:%M:%S %Z")


def format_epoch_relative(epoch: t.Optional[int]) -> str:
    if epoch is None:
        return "no data"

    as_dt = datetime.datetime.fromtimestamp(epoch / 1000, tz=datetime.timezone.utc)
    return f"{humanize.naturaltime(as_dt)}, {format_as_localtime(as_dt)}"
