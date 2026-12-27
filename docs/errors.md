# Errors

Every error has a short code for a program to act on, a message for a person, and, where HumemDB has advice apart from the reason, that advice on its own. The codes were added in 0.9.0. A code stays; the text of a message may change.

| In Python | In Rust | What it holds |
|---|---|---|
| `error.code` | `error.code()` | the code |
| `error.fix` | `error.fix()` | the form to write instead or the next step, or `None` |
| `str(error)` | `error.to_string()` | the whole message, the advice included |

The Python exception classes are those of PEP 249, as before. An error that Cypher raises as Neo4j does also has Neo4j's code: `error.neo4j_code` in Python (up to 0.8.1 it was `error.code`), the `code` field of `Error::Statement` in Rust.

```python
import humemdb

conn = humemdb.connect(":memory:")
conn.execute("CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT)")
conn.execute("INSERT INTO person VALUES (1, 'Ada')")
for statement in ["SELEC name FROM person", "INSERT INTO person VALUES (1, 'Alan')"]:
    try:
        conn.execute(statement)
    except humemdb.Error as error:
        print(type(error).__name__, error.code)
```

```text
OperationalError syntax
IntegrityError constraint
```

## Codes

| Code | What happened |
|---|---|
| `busy` | the writer or the file stayed busy, or the schema changed under the statement: the statement wrote nothing and can run again. In a script outside a transaction, the statements before it may be committed |
| `constraint` | a constraint of a table or of the graph failed |
| `corrupt` | the file is damaged |
| `data` | a value or an input file cannot be taken |
| `forbidden` | the database was opened with `restricted`, which does not take this statement, or the statement calls `fts3_tokenizer()`, which no database takes |
| `internal` | HumemDB or SQLite failed |
| `interrupted` | a check of the caller stopped the statement |
| `invalid` | the statement parses and cannot run, such as a table that does not exist |
| `io` | reading or writing the file failed, or the disk is full |
| `misuse` | the connection cannot take this call where it was made |
| `open` | the file cannot be opened or set up |
| `parameter` | a parameter is missing, or their number is wrong |
| `read_only` | something that writes was given to a read, or met a database that can only be read |
| `refused` | not supported: the advice says what to write instead |
| `rolled_back` | the transaction was rolled back |
| `syntax` | the statement does not parse |
| `timeout` | the call ran past its [time limit](call-limits.md) and was stopped |
| `too_large` | a value or a result is over a size limit |
