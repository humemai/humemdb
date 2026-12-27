"""``import_file`` and ``import_arrow`` over a server.

The server opens no file that a request names, so the client reads the data: the embedded import
reads it into a database in memory, with the same parsing and types, and the rows go to the server
in batches. An existing table is copied there by its column names and types only, so that its keys
and rules are checked by the server.
"""

import re

from . import _humemdb as embedded
from ._client import _IMPORT_BYTES, _IMPORT_ROWS, _encode, _unsupported


class ImportResult:
    """What `import_file` or `import_arrow` did over a server."""

    def __init__(self, done, skipped: int):
        self.rows = done.rows
        self.name = done.name
        self.created = done.created
        self.skipped = skipped
        self.columns = done.columns
        self.statement = done.statement

    def __repr__(self) -> str:
        return (
            f'ImportResult(name="{self.name}", rows={self.rows}, created={self.created}, '
            f"skipped={self.skipped}, columns={self.columns})"
        )


def _quoted(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _import_error(error: embedded.Error, saved: int, tables: int) -> embedded.Error:
    """The error of a request of an import: which row, and how many rows are saved already."""
    message, code, cls = str(error), error.code, type(error)
    at = re.match(r"statement (\d+): ", message)
    if at and int(at[1]) >= tables:
        message = f"row {saved + int(at[1]) - tables + 1}: {message[at.end() :]}"
        # as the embedded import raises for a row it cannot take
        if code == "constraint":
            code, cls = "data", embedded.DataError
    if saved:
        message = f"the first {saved} rows are saved, the rest are not or may not be: {message}"
    out = cls(message)
    out.code, out.fix, out.neo4j_code = code, error.fix, error.neo4j_code
    return out


def import_over(conn, method: str, data, kwargs: dict) -> ImportResult:
    on_conflict = kwargs.get("on_conflict", "fail")
    if kwargs.get("relationship") is not None:
        raise _unsupported(
            "import of relationships",
            "send conn.batch([...]) of MATCH ... CREATE statements, or import before the server starts",
        )
    if on_conflict == "replace":
        raise _unsupported(
            'on_conflict="replace"',
            "send INSERT ... ON CONFLICT ... DO UPDATE with executemany, or import before the server starts",
        )
    node = kwargs.get("node")
    target = next((kwargs[k] for k in ("table", "documents", "node") if kwargs.get(k) is not None), None)
    conn._check_open()
    local = embedded.connect(":memory:", duckdb=False)
    try:
        if target is not None:
            columns = conn.execute("SELECT name, type FROM pragma_table_info(?)", [target]).fetchall()
            if columns:
                declared = ", ".join(f"{_quoted(name)} {kind}" for name, kind in columns)
                local.execute(f"CREATE TABLE {_quoted(target)}({declared})")
            elif node is not None and node in conn._request("GET", "v1/schema")["labels"]:
                raise _unsupported(
                    f"import into the label {node}, which is mapped onto a table of another name,",
                    "name that table with table=",
                )
        # checks the arguments too, and names the line of a bad row
        done = getattr(local, method)(data, **kwargs)
        skipped = done.skipped + _send(conn, local, done, on_conflict)
    finally:
        local.close()
    return ImportResult(done, skipped)


def _send(conn, local, done, on_conflict: str) -> int:
    """Send the table and the rows that the local import made. Returns the rows skipped."""
    names = ", ".join(_quoted(name) for name, _ in done.columns)
    marks = ", ".join("?" for _ in done.columns)
    ignore = " ON CONFLICT DO NOTHING" if on_conflict == "ignore" else ""
    insert = f"INSERT INTO {_quoted(done.name)}({names}) VALUES ({marks}){ignore}"
    batch, size, saved, skipped = [], 0, 0, 0
    if done.created:
        kind = "cypher" if done.statement.startswith("CREATE NODE TABLE") else "sql"
        batch.append({kind: done.statement})
    cursor = local.execute(f"SELECT {names} FROM {_quoted(done.name)}")

    def send():
        nonlocal batch, size, saved, skipped
        rows = sum("params" in s for s in batch)
        try:
            answers = conn._post("v1/batch", {"statements": batch})["results"]
        except embedded.Error as e:
            raise _import_error(e, saved, len(batch) - rows) from e
        saved += rows
        skipped += rows - sum(a.get("changes", 0) for a in answers[len(answers) - rows :])
        batch, size = [], 0

    while chunk := cursor.fetchmany(1000):
        for row in chunk:
            params = _encode(list(row))
            batch.append({"sql": insert, "params": params})
            # about what the row adds to the request
            size += len(insert) + sum(len(str(v)) for v in params)
            if len(batch) >= _IMPORT_ROWS or size >= _IMPORT_BYTES:
                send()
    if batch:
        send()
    return skipped
