CREATE TABLE topic(id INTEGER PRIMARY KEY, name TEXT NOT NULL);
CREATE TABLE memory(id INTEGER PRIMARY KEY, text TEXT NOT NULL, kind TEXT NOT NULL,
  topic_id INTEGER NOT NULL REFERENCES topic(id), embedding BLOB NOT NULL);
-- the indexes that the search procedures read, by the names of the mapping
CREATE VIRTUAL TABLE memory_text USING fts5(text, content='memory', content_rowid='id');
CREATE VIRTUAL TABLE memory_cjk USING fts5(text, kind, content='memory', content_rowid='id', tokenize='trigram');
CREATE VIRTUAL TABLE memory_vec USING vec1(vector);
