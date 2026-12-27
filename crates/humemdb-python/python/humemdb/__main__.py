"""The command line: run one SQL or Cypher statement on a file and print the rows as JSON lines.

    humemdb memory.db "SELECT id, body FROM note WHERE id = ?" --param 1
    humemdb memory.db --cypher "MATCH (n:note) RETURN n.body AS body"
    humemdb memory.db --advise "SELECT id FROM note WHERE kind = ?"
    humemdb memory.db --repair-checksums

``humemdb serve memory.db`` starts the server instead, so that several programs share the file over
HTTP (``humemdb serve --help``). ``humemdb mcp`` passes MCP messages to that server.

Also ``python -m humemdb``. For a shell that has no Python session of its own, such as an agent's.
"""

import argparse
import json
import signal
import sys

import humemdb


class _NotStored(ValueError):
    pass


def _value(text: str):
    """A parameter's value: JSON when it parses (5, "text", [1, 2], null), else the text.

    ``NaN`` is not stored as a value (SQLite keeps NULL for it), so a JSON value that holds it
    raises ``_NotStored``; text such as ``NaNosecond`` is not JSON and stays text.
    """
    seen_nan = []

    def constant(name: str) -> float:
        if name == "NaN":
            seen_nan.append(name)
        return float(name)

    try:
        value = json.loads(text, parse_constant=constant)
    except ValueError:
        return text
    if seen_nan:
        raise _NotStored("NaN")
    return value


def _line(row: dict) -> str:
    return json.dumps(row, ensure_ascii=False, default=str)


def _serve(args: list[str]) -> int:
    from humemdb._humemdb import _serve

    # the server handles these itself: Python's handlers do not run while it does
    signal.signal(signal.SIGINT, signal.SIG_DFL)
    signal.signal(signal.SIGTERM, signal.SIG_DFL)
    return _serve(args)


def main(argv: list[str] | None = None) -> int:
    argv = sys.argv[1:] if argv is None else argv
    if argv[:1] == ["serve"]:
        return _serve(argv[1:])
    if argv[:1] == ["mcp"]:
        from humemdb._mcp import main as mcp

        return mcp(argv[1:])
    parser = argparse.ArgumentParser(
        prog="humemdb",
        description="Run one SQL or Cypher statement on a HumemDB file, print rows as JSON lines.",
        epilog="humemdb serve FILE serves the file over HTTP. humemdb mcp forwards MCP over stdin and stdout.",
    )
    parser.add_argument("database", help="the file; it is created when it does not exist")
    parser.add_argument(
        "statement",
        nargs="?",
        help="one statement; omit it, or write -, to read it from standard input",
    )
    parser.add_argument("--cypher", action="store_true", help="the statement is Cypher, not SQL")
    parser.add_argument(
        "--advise",
        action="store_true",
        help="do not run the statement: print the indexes that would serve it",
    )
    parser.add_argument(
        "-p",
        "--param",
        action="append",
        default=[],
        metavar="[NAME=]VALUE",
        help="a parameter, its value JSON when it parses and text otherwise: Cypher takes NAME=VALUE "
        "for $NAME, SQL takes the values in order for the ? marks",
    )
    parser.add_argument(
        "--durability",
        choices=["strict", "relaxed"],
        help="what a commit promises after a power cut (default relaxed: a power cut may lose the newest commits; strict: the log is on the device)",
    )
    parser.add_argument(
        "--repair-checksums",
        action="store_true",
        help="write the page checksums of the file again, after another SQLite program wrote it "
        "(a Litestream restore, the sqlite3 shell); needs no statement, refuses a file that fails "
        "PRAGMA integrity_check",
    )
    parser.add_argument("--version", action="version", version=f"humemdb {humemdb.__version__}")
    args = parser.parse_intermixed_args(argv)
    if args.database in ("serve", "mcp"):
        parser.error(f"`{args.database}` is a command. To run a statement on that file, write ./{args.database}")
    if args.repair_checksums:
        try:
            humemdb.repair_checksums(args.database)
        except humemdb.Error as e:
            print(f"humemdb: {e}", file=sys.stderr)
            return 1
        return 0
    statement = args.statement
    if statement is None or statement == "-":
        statement = sys.stdin.read()
    named = {}
    ordered = []
    for text in args.param:
        name, equals, value = text.partition("=")
        if args.cypher and not (equals and name):
            parser.error(f"--param {text!r}: a Cypher parameter is NAME=VALUE")
        try:
            if args.cypher:
                named[name] = _value(value)
            else:
                # a SQL parameter is the whole text: `a=b` is the text "a=b"
                ordered.append(_value(text))
        except _NotStored as error:
            quoted = f'{name}="{error}"' if args.cypher else f'"{error}"'
            parser.error(
                f"--param {text!r}: {error} cannot be stored (SQLite keeps NULL for NaN); "
                f"to pass the text, quote it as JSON: --param '{quoted}'"
            )
    try:
        connection = humemdb.connect(args.database, durability=args.durability)
        # each call is its own transaction: VACUUM cannot run inside one
        if args.advise:
            for row in connection.advise(statement, named).data():
                print(_line(row))
        elif args.cypher:
            result = connection.cypher(statement, named)
            for row in result.data():
                print(_line(row))
            for notice in result.notices:
                print(f"notice: {notice}", file=sys.stderr)
            counters = result.counters
            if counters is not None and counters.contains_updates:
                print(
                    _line(
                        {
                            "nodes_created": counters.nodes_created,
                            "nodes_deleted": counters.nodes_deleted,
                            "relationships_created": counters.relationships_created,
                            "relationships_deleted": counters.relationships_deleted,
                            "properties_set": counters.properties_set,
                        }
                    )
                )
        else:
            cursor = connection.execute(statement, ordered)
            if cursor.description is None:
                print(_line({"changed": max(cursor.rowcount, 0)}))
            else:
                names = [column[0] for column in cursor.description]
                for row in cursor.fetchall():
                    print(_line(dict(zip(names, row, strict=True))))
        connection.close()
    except humemdb.Error as error:
        print(f"humemdb: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
