//! The types that foreign-key columns get (#1327, #1353).

use humemdb::{Database, Value};

#[test]
fn the_type_of_a_foreign_key_is_its_column_name() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE person (id INTEGER PRIMARY KEY);
         CREATE TABLE orders (id INTEGER PRIMARY KEY,
           buyer INTEGER REFERENCES person (id),
           buyer_id INTEGER REFERENCES person (id),
           buyer_id_id INTEGER REFERENCES person (id),
           seller_id INTEGER REFERENCES person (id));
         INSERT INTO person VALUES (1), (2), (3), (4);
         INSERT INTO orders VALUES (100, 1, 2, 4, 3)",
    )
    .unwrap();
    for (rel_type, person) in [
        ("buyer", 1),
        ("buyer_id", 2),
        ("buyer_id_id", 4),
        ("seller_id", 3),
    ] {
        let query = format!("MATCH (:orders)-[:{rel_type}]->(p) RETURN p.id");
        let found = db.cypher(&query, &[]).unwrap().to_values();
        assert_eq!(found, [[Value::Integer(person)]], "{query}");
    }
}
