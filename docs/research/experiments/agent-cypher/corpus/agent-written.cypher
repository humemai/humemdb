// Cypher a coding agent writes for typical memory tasks, written by hand for this note (Apache-2.0).
// No model was called. Each statement answers one task over the `agent` fixture, in the style the
// frameworks' prompts teach: the LangChain few-shot examples (graph_prompting.ipynb), the
// GraphCypherQAChain template (use only the schema's labels and types, return named columns), and
// the Neo4j memory server's tools (MERGE by name, observations as a list).
// A block is `// key: value` lines, the statement, then a line `;`.

// id: agent.recall_topic
// task: recall what I know about a topic
// fixture: agent
// params: {"topic": "work"}
MATCH (u:User {id: 'u1'})-[:REMEMBERS]->(m:Memory)-[:ABOUT]->(t:Topic {name: $topic})
RETURN m.text AS memory, m.created_at AS created_at
ORDER BY m.created_at DESC
;
// id: agent.recent_memories
// task: the five newest memories of a user
// fixture: agent
// params: {"user_id": "u1"}
MATCH (u:User {id: $user_id})-[:REMEMBERS]->(m:Memory)
RETURN m.id AS id, m.text AS text
ORDER BY m.created_at DESC
LIMIT 5
;
// id: agent.who_do_i_know
// task: people the user knows, oldest acquaintance first
// fixture: agent
// params: {}
MATCH (:User {id: 'u1'})-[k:KNOWS]->(p:Person)
RETURN p.name AS name, k.since AS since
ORDER BY since
;
// id: agent.friends_of_friends
// task: people two steps away who the user does not know yet
// fixture: agent
// params: {}
MATCH (u:User {id: 'u1'})-[:KNOWS]->(:Person)-[:KNOWS]->(fof:Person)
WHERE NOT (u)-[:KNOWS]->(fof)
RETURN DISTINCT fof.name AS name
ORDER BY name
;
// id: agent.people_on_topic
// task: people mentioned in memories about a topic
// fixture: agent
// params: {"topic": "chess"}
MATCH (p:Person)<-[:MENTIONS]-(m:Memory)-[:ABOUT]->(:Topic {name: $topic})
RETURN DISTINCT p.name AS person
;
// id: agent.count_per_topic
// task: how many memories per topic
// fixture: agent
// params: {}
MATCH (m:Memory)-[:ABOUT]->(t:Topic)
RETURN t.name AS topic, count(m) AS memories
ORDER BY memories DESC, topic
;
// id: agent.search_text
// task: memories whose text mentions a word, any case
// fixture: agent
// params: {"word": "CHESS"}
MATCH (m:Memory)
WHERE toLower(m.text) CONTAINS toLower($word)
RETURN m.id AS id, m.text AS text
;
// id: agent.last_messages
// task: the last two messages of a session
// fixture: agent
// params: {"session_id": "sess1"}
MATCH (:Session {id: $session_id})-[:HAS_MESSAGE]->(msg:Message)
RETURN msg.role AS role, msg.content AS content
ORDER BY msg.ts DESC
LIMIT 2
;
// id: agent.thread_after
// task: the messages that follow a message, up to five steps
// fixture: agent
// params: {"message_id": "msg1"}
MATCH (:Message {id: $message_id})-[:NEXT*1..5]->(later:Message)
RETURN later.content AS content
ORDER BY later.ts
;
// id: agent.important
// task: memories with importance 4 or more
// fixture: agent
// params: {"min": 4}
MATCH (m:Memory)
WHERE m.importance >= $min
RETURN m.text AS text, m.importance AS importance
ORDER BY importance DESC
;
// id: agent.topics_without_memories
// task: topics nothing is remembered about
// fixture: agent
// params: {}
MATCH (t:Topic)
WHERE NOT (t)<-[:ABOUT]-(:Memory)
RETURN t.name AS topic
;
// id: agent.people_and_memories
// task: every person with the memories that mention them, if any
// fixture: agent
// params: {}
MATCH (p:Person)
OPTIONAL MATCH (p)<-[:MENTIONS]-(m:Memory)
RETURN p.name AS person, collect(m.text) AS memories
ORDER BY person
;
// id: agent.preferences
// task: the user's preferences, strongest first
// fixture: agent
// params: {}
MATCH (:User {id: 'u1'})-[p:PREFERS]->(t:Topic)
RETURN t.name AS topic, p.strength AS strength
ORDER BY strength DESC
;
// id: agent.store_memory
// task: store a new memory and link it to the user and a topic
// fixture: agent
// params: {"id": "mem5", "text": "Taylor flies to Lisbon in May", "topic": "travel"}
MATCH (u:User {id: 'u1'}), (t:Topic {name: $topic})
CREATE (m:Memory {id: $id, text: $text, kind: 'event', importance: 3, created_at: datetime()})
CREATE (u)-[:REMEMBERS]->(m)
CREATE (m)-[:ABOUT]->(t)
RETURN m.id AS id
;
// id: agent.upsert_person
// task: add a person once, or update the existing one
// fixture: agent
// params: {"name": "Erin", "role": "recruiter"}
MERGE (p:Person {name: $name})
ON CREATE SET p.role = $role, p.created_at = datetime()
ON MATCH SET p.role = coalesce(p.role, $role)
RETURN p.name AS name, p.role AS role
;
// id: agent.link_memory_topic
// task: link an existing memory to a topic once
// fixture: agent
// params: {"id": "mem4", "topic": "travel"}
MATCH (m:Memory {id: $id}), (t:Topic {name: $topic})
MERGE (m)-[:ABOUT]->(t)
RETURN count(*) AS linked
;
// id: agent.update_preference
// task: change how strong a preference is
// fixture: agent
// params: {"topic": "chess", "strength": 0.7}
MATCH (:User {id: 'u1'})-[p:PREFERS]->(:Topic {name: $topic})
SET p.strength = $strength
RETURN p.strength AS strength
;
// id: agent.forget_memory
// task: forget a memory and its links
// fixture: agent
// params: {"id": "mem3"}
MATCH (m:Memory {id: $id})
DETACH DELETE m
;
// id: agent.clear_role
// task: drop a property that is no longer true
// fixture: agent
// params: {"name": "Dan"}
MATCH (p:Person {name: $name})
REMOVE p.role
RETURN p.name AS name, p.role AS role
;
// id: agent.append_message
// task: append a message after the newest one of a session
// fixture: agent
// params: {"session_id": "sess1", "id": "msg4", "content": "Sure."}
MATCH (s:Session {id: $session_id})-[:HAS_MESSAGE]->(last:Message)
WHERE NOT (last)-[:NEXT]->()
CREATE (s)-[:HAS_MESSAGE]->(new:Message {id: $id, role: 'assistant', content: $content, ts: datetime()})
CREATE (last)-[:NEXT]->(new)
RETURN new.id AS id
;
// id: agent.duplicate_people
// task: find people stored twice under the same name in another case
// fixture: agent
// params: {}
MATCH (a:Person), (b:Person)
WHERE a.name < b.name AND toLower(a.name) = toLower(b.name)
RETURN a.name AS first, b.name AS second
;
// id: agent.how_connected
// task: the shortest chain of acquaintances between two people
// fixture: agent
// params: {"from": "Alice", "to": "Dan"}
MATCH p = shortestPath((a:Person {name: $from})-[:KNOWS*]-(b:Person {name: $to}))
RETURN [n IN nodes(p) | n.name] AS chain, length(p) AS hops
;
// id: agent.reachable
// task: everyone reachable through acquaintances, at any distance
// fixture: agent
// params: {}
MATCH (:User {id: 'u1'})-[:KNOWS*]->(p:Person)
RETURN DISTINCT p.name AS name
ORDER BY name
;
// id: agent.memories_in_range
// task: memories from a date range
// fixture: agent
// params: {"from": "2026-03-02", "to": "2026-03-06"}
MATCH (m:Memory)
WHERE m.created_at >= datetime($from) AND m.created_at < datetime($to)
RETURN m.id AS id
ORDER BY m.created_at
;
// id: agent.users_with_topic
// task: users who remember anything about a topic
// fixture: agent
// params: {"topic": "food"}
MATCH (u:User)
WHERE EXISTS { (u)-[:REMEMBERS]->(:Memory)-[:ABOUT]->(:Topic {name: $topic}) }
RETURN u.name AS user
;
// id: agent.batch_memories
// task: store several memories in one call
// fixture: agent
// params: {"memories": [{"id": "mem6", "text": "Carol likes jazz", "topic": "travel"}, {"id": "mem7", "text": "Bob moved to Utrecht", "topic": "travel"}]}
UNWIND $memories AS row
MATCH (u:User {id: 'u1'}), (t:Topic {name: row.topic})
MERGE (m:Memory {id: row.id})
SET m.text = row.text, m.created_at = datetime()
MERGE (u)-[:REMEMBERS]->(m)
MERGE (m)-[:ABOUT]->(t)
RETURN count(m) AS stored
;
// id: agent.texts_as_list
// task: one list of the user's memory texts, short ones only
// fixture: agent
// params: {}
MATCH (:User {id: 'u1'})-[:REMEMBERS]->(m:Memory)
WITH collect(m.text) AS texts
RETURN [t IN texts WHERE size(t) < 32] AS short_texts
;
// id: agent.importance_bucket
// task: label memories as high, medium, or low importance
// fixture: agent
// params: {}
MATCH (m:Memory)
RETURN m.id AS id,
  CASE WHEN m.importance >= 4 THEN 'high' WHEN m.importance >= 3 THEN 'medium' ELSE 'low' END AS bucket
ORDER BY id
;
// id: agent.relationship_overview
// task: which kinds of links the user has, and how many
// fixture: agent
// params: {}
MATCH (:User {id: 'u1'})-[r]->()
RETURN type(r) AS relationship, count(*) AS n
ORDER BY relationship
;
// id: agent.schema_labels
// task: look at the schema before writing a query
// fixture: agent
// params: {}
CALL db.labels() YIELD label
RETURN label
ORDER BY label
;
// id: agent.by_element_id
// task: fetch a node by the id an earlier answer returned
// fixture: agent
// params: {}
MATCH (m:Memory {id: 'mem1'})
WITH elementId(m) AS eid
MATCH (n) WHERE elementId(n) = eid
RETURN n.text AS text
;
// id: agent.count_subquery
// task: people with the number of acquaintances each has
// fixture: agent
// params: {}
MATCH (p:Person)
RETURN p.name AS name, COUNT { (p)-[:KNOWS]-() } AS degree
ORDER BY degree DESC, name
;
// id: agent.recall_union
// task: memories about a topic or mentioning a person, in one list
// fixture: agent
// params: {"topic": "food", "person": "Bob"}
MATCH (m:Memory)-[:ABOUT]->(:Topic {name: $topic})
RETURN m.id AS id
UNION
MATCH (m:Memory)-[:MENTIONS]->(:Person {name: $person})
RETURN m.id AS id
;
// id: agent.map_projection
// task: memories as small maps for the model's context
// fixture: agent
// params: {"kind": "fact"}
MATCH (m:Memory {kind: $kind})
RETURN m {.id, .text, .importance} AS memory
ORDER BY memory.id
;
// id: agent.default_role
// task: people with their role, or unknown
// fixture: agent
// params: {}
MATCH (p:Person)
RETURN p.name AS name, coalesce(p.role, 'unknown') AS role
ORDER BY name
;
// id: agent.set_properties
// task: update several properties of a memory from a map
// fixture: agent
// params: {"id": "mem2", "props": {"importance": 5, "kind": "fact"}}
MATCH (m:Memory {id: $id})
SET m += $props
RETURN m.importance AS importance
;
// id: agent.similar_by_function
// task: the memories closest to a query embedding, by a similarity function
// fixture: agent
// params: {"embedding": [0.1, 0.85, 0.05, 0.0]}
MATCH (m:Memory)
WITH m, vector.similarity.cosine(m.embedding, $embedding) AS score
RETURN m.id AS id, round(score, 3) AS score
ORDER BY score DESC
LIMIT 2
;
// id: agent.similar_by_index
// task: the memories closest to a query embedding, through the vector index
// fixture: agent
// params: {"embedding": [0.1, 0.85, 0.05, 0.0]}
CALL db.index.vector.queryNodes('memory_embedding', 2, $embedding) YIELD node, score
RETURN node.id AS id, round(score, 3) AS score
;
// id: agent.active_topics
// task: topics with at least two memories
// fixture: agent
// params: {}
MATCH (m:Memory)-[:ABOUT]->(t:Topic)
WITH t, count(m) AS n
WHERE n >= 2
RETURN t.name AS topic, n
;
// id: agent.add_observation
// task: add an observation to a list property, once
// fixture: agent
// params: {"name": "Alice", "note": "prefers email"}
MATCH (p:Person {name: $name})
SET p.notes = CASE WHEN $note IN coalesce(p.notes, []) THEN p.notes ELSE coalesce(p.notes, []) + $note END
RETURN p.notes AS notes
;
// id: agent.mentions_between
// task: memories that mention a person the user knows
// fixture: agent
// params: {}
MATCH (u:User {id: 'u1'})-[:REMEMBERS]->(m:Memory)-[:MENTIONS]->(p:Person)<-[:KNOWS]-(u)
RETURN m.text AS memory, p.name AS person
ORDER BY person
;
