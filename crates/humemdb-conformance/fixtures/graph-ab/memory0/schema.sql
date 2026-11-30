CREATE TABLE person (id INTEGER PRIMARY KEY, name TEXT NOT NULL UNIQUE, city TEXT);
CREATE TABLE session (id INTEGER PRIMARY KEY, title TEXT NOT NULL, started_at TEXT NOT NULL);
CREATE TABLE message (id INTEGER PRIMARY KEY, seq INTEGER NOT NULL, text TEXT NOT NULL,
       session_id INTEGER NOT NULL REFERENCES session(id), author_id INTEGER REFERENCES person(id));
CREATE TABLE tool (id INTEGER PRIMARY KEY, name TEXT NOT NULL UNIQUE, version TEXT);
CREATE TABLE fact (id INTEGER PRIMARY KEY, predicate TEXT NOT NULL, object TEXT NOT NULL,
       subject_id INTEGER NOT NULL REFERENCES person(id), source_id INTEGER REFERENCES message(id),
       superseded_by INTEGER REFERENCES fact(id));
CREATE TABLE message_tool (message_id INTEGER NOT NULL REFERENCES message(id),
       tool_id INTEGER NOT NULL REFERENCES tool(id), ok INTEGER, PRIMARY KEY (message_id, tool_id));
CREATE INDEX message_session ON message(session_id);
CREATE INDEX message_author ON message(author_id);
CREATE INDEX fact_subject ON fact(subject_id);
CREATE INDEX fact_source ON fact(source_id);
CREATE INDEX fact_superseded ON fact(superseded_by);
CREATE INDEX message_tool_tool ON message_tool(tool_id);
