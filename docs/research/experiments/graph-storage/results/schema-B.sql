-- Design B after the twenty statements.

CREATE TABLE edge (id INTEGER PRIMARY KEY, type TEXT NOT NULL, src INTEGER NOT NULL REFERENCES node(id), dst INTEGER NOT NULL REFERENCES node(id), props TEXT NOT NULL DEFAULT '{}' CHECK (json_valid(props) AND json_type(props) = 'object'));
CREATE TABLE node (id INTEGER PRIMARY KEY, props TEXT NOT NULL DEFAULT '{}' CHECK (json_valid(props) AND json_type(props) = 'object'));
CREATE TABLE node_label (label TEXT NOT NULL, node_id INTEGER NOT NULL REFERENCES node(id), PRIMARY KEY (label, node_id)) WITHOUT ROWID;
CREATE INDEX edge_dst ON edge(dst, type);
CREATE INDEX edge_src ON edge(src, type);
CREATE INDEX node_key ON node(props ->> 'id');
CREATE INDEX node_label_node ON node_label(node_id);
CREATE INDEX node_name ON node(props ->> 'name');
CREATE TRIGGER edge_ends BEFORE INSERT ON edge WHEN NOT EXISTS (SELECT 1 FROM node WHERE id = NEW.src) OR NOT EXISTS (SELECT 1 FROM node WHERE id = NEW.dst) BEGIN SELECT RAISE(ABORT, 'relationship end does not exist'); END;
CREATE TRIGGER edge_moved BEFORE UPDATE OF src, dst ON edge WHEN NOT EXISTS (SELECT 1 FROM node WHERE id = NEW.src) OR NOT EXISTS (SELECT 1 FROM node WHERE id = NEW.dst) BEGIN SELECT RAISE(ABORT, 'relationship end does not exist'); END;
CREATE TRIGGER node_deleted AFTER DELETE ON node BEGIN DELETE FROM edge WHERE src = OLD.id OR dst = OLD.id; DELETE FROM node_label WHERE node_id = OLD.id; END;
CREATE TRIGGER node_id_fixed BEFORE UPDATE OF id ON node WHEN NEW.id <> OLD.id BEGIN SELECT RAISE(ABORT, 'the id is the identity of a node'); END;
