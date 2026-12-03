# Quickstart in Rust

[Add HumemDB to a project](install.md#rust), put this in `src/main.rs`, and run `cargo run`.

A `Database` is one file, or one database in memory. It is cheap to clone and can be shared between threads. `transaction` runs a closure in one transaction that SQL and Cypher share: it commits when the closure returns `Ok`, and rolls back when it returns `Err` or panics.

```rust
use humemdb::{Database, Value};

fn main() -> Result<(), humemdb::Error> {
    // or a file: Database::open("memory.db")
    let db = Database::open_in_memory()?;
    db.execute_batch(
        "CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT);
         CREATE TABLE knows(
             src INTEGER REFERENCES person(id),
             dst INTEGER REFERENCES person(id),
             PRIMARY KEY (src, dst)
         );",
    )?;

    db.transaction(|tx| {
        tx.execute("INSERT INTO person VALUES (?1, ?2)", &[1.into(), "Ada".into()])?;
        tx.execute("INSERT INTO person VALUES (?1, ?2)", &[2.into(), "Grace".into()])?;
        tx.execute("INSERT INTO knows VALUES (?1, ?2)", &[1.into(), 2.into()])?;
        // Cypher sees the transaction's own SQL writes
        let rows = tx.cypher(
            "MATCH (a:person)-[:knows]->(b:person) WHERE a.id = $id RETURN b.name AS name",
            &[("id", 1.into())],
        )?;
        assert_eq!(rows.columns, vec!["name"]);
        assert_eq!(rows.to_values(), vec![vec![Value::from("Grace")]]);
        Ok(())
    })?;

    let count = db.query("SELECT count(*) FROM person", &[])?;
    assert_eq!(count.to_values(), vec![vec![Value::from(2)]]);
    println!("ok");
    Ok(())
}
```

`execute`, `execute_batch`, and `query` run SQL, and `cypher` runs a Cypher read, a `CREATE`, `MERGE`, `SET`, `REMOVE`, or `DELETE`, or a schema command. Outside a transaction, each call is its own transaction. The rows of both come back as `Rows`: the column names and a list of values.

An error is a `humemdb::Error`. Its text names what is wrong, and a refusal names the fix:

```rust
use humemdb::{Database, Error};

fn main() -> Result<(), humemdb::Error> {
    let db = Database::open_in_memory()?;
    db.execute("CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT)", &[])?;

    let refused = db.cypher("MATCH (p:person) SET p:Admin", &[]);
    match refused {
        Err(error @ Error::Refused { .. }) => println!("{error}"),
        other => panic!("expected a refusal, got {other:?}"),
    }
    Ok(())
}
```
