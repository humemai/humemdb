"""Several statements as one transaction: ``Connection.batch`` on a file, and what both forms check."""

import array
import re
import sys
from collections.abc import Mapping

from ._humemdb import Error, ProgrammingError

# A block comment ends at its first */, and one that never does runs to the end. Nothing that matched
# is tried a second way (`*+`), so that a long line of dashes takes no longer than its length.
BLANKS = re.compile(r"\ufeff?(?:\s|--[^\n]*+|/\*(?:[^*]|\*(?!/))*+(?:\*/|\Z))*+")
_TRANSACTION_WORDS = {"begin", "commit", "end", "rollback", "savepoint", "release"}


def is_transaction_statement(sql: str) -> bool:
    word = re.match(r"[A-Za-z]*", sql[BLANKS.match(sql).end() :]).group()
    return word.lower() in _TRANSACTION_WORDS


def refusal(cls, message: str, code: str, fix: str | None = None) -> Error:
    """An exception of the package with its `code` and `fix`."""
    error = cls(f"{message}: {fix}" if fix else message)
    error.code = code
    error.fix = fix
    return error


def checked(statements) -> list[tuple[str, str, object]]:
    """Each statement as ("sql" or "cypher", text, params), checked before any runs."""
    out = []
    for i, statement in enumerate(statements):
        keys = set(statement) if isinstance(statement, Mapping) else set()
        kinds = keys & {"sql", "cypher"}
        if len(kinds) != 1 or keys - {"sql", "cypher", "params"}:
            raise refusal(
                ProgrammingError,
                f"statement {i}: a statement of a batch is a dict with sql or cypher, one of them, and params",
                "invalid",
                'write {"sql": "...", "params": [...]} or {"cypher": "...", "params": {...}}',
            )
        kind = kinds.pop()
        out.append((kind, statement[kind], statement.get("params")))
    return out


def step_parts(value: Mapping) -> tuple[int, str]:
    """``{"$step": n, "column": name}`` taken apart."""
    n, column = value.get("$step"), value.get("column")
    if len(value) != 2 or not isinstance(n, int) or not isinstance(column, str):
        raise refusal(ProgrammingError, "not a step", "invalid", 'write a step as {"$step": 0, "column": "id"}')
    return n, column


def _step_value(done: list, n: int, column: str):
    if not 0 <= n < len(done):
        raise refusal(ProgrammingError, f"$step {n} does not name an earlier statement", "invalid")
    result = done[n]
    if hasattr(result, "fetchone"):
        names = [d[0] for d in result.description or ()]
        row = result._first()
    else:
        names = result.keys()
        row = result.records[0] if len(result) else None
    if column not in names:
        raise refusal(ProgrammingError, f"$step {n} has no column {column!r}", "invalid")
    if row is None:
        raise refusal(ProgrammingError, f"$step {n} returned no row", "invalid")
    return row[names.index(column)]


def vector_bytes(floats) -> bytes:
    """The blob of 32-bit floats, little-endian on every machine, that a stored vector is."""
    floats = array.array("f", floats)
    if sys.byteorder == "big":
        floats.byteswap()
    return floats.tobytes()


def _sql_step(step: Mapping, done: list):
    """A step as a parameter of SQL, which takes no lists: a stored vector that Cypher gave is sent as its bytes."""
    n, column = step_parts(step)
    value = _step_value(done, n, column)
    if isinstance(value, list) and done[n]._is_vector(column):
        return vector_bytes(value)
    return value


def _fill(value, done: list):
    """`value` with each ``$step`` replaced by what it names."""
    if isinstance(value, Mapping):
        if "$step" in value:
            return _step_value(done, *step_parts(value))
        return {k: _fill(v, done) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_fill(v, done) for v in value]
    return value


def _at(i: int, error: Error) -> Error:
    """The error, saying which statement of the batch raised it."""
    out = type(error)(f"statement {i}: {error}")
    out.code, out.fix, out.neo4j_code = error.code, error.fix, error.neo4j_code
    return out


def batch(conn, statements) -> list:
    done = []
    steps = checked(statements)
    with conn.transaction():
        for i, (kind, text, params) in enumerate(steps):
            try:
                if kind == "sql":
                    if params is not None and not isinstance(params, (str, Mapping)):
                        params = [_sql_step(v, done) if isinstance(v, Mapping) and "$step" in v else v for v in params]
                    done.append(conn.execute(text, params))
                else:
                    if isinstance(params, Mapping):
                        params = {k: _fill(v, done) for k, v in params.items()}
                    done.append(conn.cypher(text, params))
            except Error as e:
                raise _at(i, e) from e
    return done
