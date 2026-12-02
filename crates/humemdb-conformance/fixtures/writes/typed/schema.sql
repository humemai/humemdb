-- A list stored as JSON text and a datetime stored as text, the two values that a JSON reply cannot carry as such (#226).
CREATE TABLE Doc(id INTEGER PRIMARY KEY, vec TEXT, at TEXT);
