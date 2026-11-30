// Small graphs for the corpus run, one per source. Written for this note (Apache-2.0).
// A line `// fixture: <name>` starts a fixture; a line `;` ends a statement.
// Labels, relationship types, properties and index names follow what each framework writes and
// reads at the pinned commit. Vectors have 4 dimensions. Every statement of the corpus runs in a
// transaction that is rolled back, so each one sees exactly this data.

// fixture: graphiti
CREATE FULLTEXT INDEX node_name_and_summary IF NOT EXISTS FOR (n:Entity) ON EACH [n.name, n.summary, n.group_id]
;
CREATE FULLTEXT INDEX edge_name_and_fact IF NOT EXISTS FOR ()-[e:RELATES_TO]-() ON EACH [e.name, e.fact, e.group_id]
;
CREATE FULLTEXT INDEX episode_content IF NOT EXISTS FOR (e:Episodic) ON EACH [e.content, e.source, e.source_description, e.group_id]
;
CREATE FULLTEXT INDEX community_name IF NOT EXISTS FOR (n:Community) ON EACH [n.name, n.group_id]
;
CREATE (a:Entity:Person {uuid: 'n1', name: 'Alice', group_id: 'g1', summary: 'Alice is an engineer', name_embedding: [0.1, 0.2, 0.3, 0.4], created_at: datetime('2026-01-01T00:00:00Z')})
CREATE (b:Entity:Person {uuid: 'n2', name: 'Bob', group_id: 'g1', summary: 'Bob likes chess', name_embedding: [0.4, 0.3, 0.2, 0.1], created_at: datetime('2026-01-02T00:00:00Z')})
CREATE (c:Entity {uuid: 'n3', name: 'Chess club', group_id: 'g1', summary: 'a club', name_embedding: [0.2, 0.2, 0.2, 0.2], created_at: datetime('2026-01-03T00:00:00Z')})
CREATE (e1:Episodic {uuid: 'ep1', name: 'chat 1', group_id: 'g1', source: 'message', source_description: 'chat', content: 'Alice met Bob at the chess club', valid_at: datetime('2026-01-01T00:00:00Z'), created_at: datetime('2026-01-01T00:00:00Z'), entity_edges: ['r1']})
CREATE (e2:Episodic {uuid: 'ep2', name: 'chat 2', group_id: 'g1', source: 'message', source_description: 'chat', content: 'Bob joined the chess club', valid_at: datetime('2026-02-01T00:00:00Z'), created_at: datetime('2026-02-01T00:00:00Z'), entity_edges: ['r2']})
CREATE (s:Saga {uuid: 's1', name: 'trip', group_id: 'g1', summary: 'a saga', created_at: datetime('2026-01-01T00:00:00Z'), first_episode_uuid: 'ep1', last_episode_uuid: 'ep2'})
CREATE (cm:Community {uuid: 'c1', name: 'chess people', group_id: 'g1', summary: 'people who play chess', name_embedding: [0.3, 0.3, 0.2, 0.2], created_at: datetime('2026-01-05T00:00:00Z')})
CREATE (a)-[:RELATES_TO {uuid: 'r1', name: 'KNOWS', fact: 'Alice knows Bob', group_id: 'g1', episodes: ['ep1'], fact_embedding: [0.1, 0.2, 0.3, 0.4], created_at: datetime('2026-01-01T00:00:00Z'), valid_at: datetime('2026-01-01T00:00:00Z')}]->(b)
CREATE (b)-[:RELATES_TO {uuid: 'r2', name: 'MEMBER_OF', fact: 'Bob is a member of the chess club', group_id: 'g1', episodes: ['ep2'], fact_embedding: [0.4, 0.3, 0.2, 0.1], created_at: datetime('2026-02-01T00:00:00Z'), valid_at: datetime('2026-02-01T00:00:00Z')}]->(c)
CREATE (e1)-[:MENTIONS {uuid: 'm1', group_id: 'g1', created_at: datetime('2026-01-01T00:00:00Z')}]->(a)
CREATE (e1)-[:MENTIONS {uuid: 'm2', group_id: 'g1', created_at: datetime('2026-01-01T00:00:00Z')}]->(b)
CREATE (e2)-[:MENTIONS {uuid: 'm3', group_id: 'g1', created_at: datetime('2026-02-01T00:00:00Z')}]->(c)
CREATE (cm)-[:HAS_MEMBER {uuid: 'h1', group_id: 'g1', created_at: datetime('2026-01-05T00:00:00Z')}]->(a)
CREATE (cm)-[:HAS_MEMBER {uuid: 'h2', group_id: 'g1', created_at: datetime('2026-01-05T00:00:00Z')}]->(b)
CREATE (s)-[:HAS_EPISODE {uuid: 'he1', group_id: 'g1', created_at: datetime('2026-01-01T00:00:00Z')}]->(e1)
CREATE (s)-[:HAS_EPISODE {uuid: 'he2', group_id: 'g1', created_at: datetime('2026-02-01T00:00:00Z')}]->(e2)
CREATE (e1)-[:NEXT_EPISODE {uuid: 'ne1', group_id: 'g1', created_at: datetime('2026-02-01T00:00:00Z')}]->(e2)
;

// fixture: cognee
CREATE (d:__Node__:TextDocument {id: 'd1', name: 'notes.txt', type: 'TextDocument', belongs_to_set: ['set1'], updated_at: 1767225600000})
CREATE (c:__Node__:DocumentChunk {id: 'c1', name: 'chunk 1', type: 'DocumentChunk', text: 'Alice met Bob', chunk_index: 0, belongs_to_set: ['set1']})
CREATE (a:__Node__:Entity {id: 'n1', name: 'alice', type: 'Entity', description: 'a person', belongs_to_set: ['set1'], feedback_weight: 0.5})
CREATE (b:__Node__:Entity {id: 'n2', name: 'bob', type: 'Entity', description: 'a person', belongs_to_set: ['set1'], feedback_weight: 0.5})
CREATE (t:__Node__:EntityType {id: 'n3', name: 'person', type: 'EntityType'})
CREATE (ts:__Node__:Timestamp {id: 'n4', name: '2026-01-01', type: 'Timestamp', time_at: 1767225600000, timestamp_str: '2026-01-01'})
CREATE (ns:__Node__:NodeSet {id: 'ns1', name: 'set1', type: 'NodeSet'})
CREATE (c)-[:is_part_of {relationship_name: 'is_part_of', edge_object_id: 'r0'}]->(d)
CREATE (c)-[:contains {relationship_name: 'contains', edge_object_id: 'r1', feedback_weight: 0.5}]->(a)
CREATE (c)-[:contains {relationship_name: 'contains', edge_object_id: 'r2', feedback_weight: 0.5}]->(b)
CREATE (a)-[:is_a {relationship_name: 'is_a', edge_object_id: 'r3'}]->(t)
CREATE (b)-[:is_a {relationship_name: 'is_a', edge_object_id: 'r4'}]->(t)
CREATE (a)-[:knows {relationship_name: 'knows', edge_object_id: 'r5'}]->(b)
CREATE (a)-[:belongs_to_set {relationship_name: 'belongs_to_set'}]->(ns)
CREATE (c)-[:made_from {relationship_name: 'made_from'}]->(ts)
;

// fixture: langchain-neo4j
CREATE VECTOR INDEX vector IF NOT EXISTS FOR (c:Chunk) ON c.embedding OPTIONS {indexConfig: {`vector.dimensions`: 4, `vector.similarity_function`: 'cosine'}}
;
CREATE FULLTEXT INDEX keyword IF NOT EXISTS FOR (c:Chunk) ON EACH [c.text]
;
CREATE (:Chunk {id: 'k1', text: 'Alice met Bob', embedding: [0.1, 0.2, 0.3, 0.4], source: 'doc1'})
CREATE (:Chunk {id: 'k2', text: 'Bob plays chess', embedding: [0.4, 0.3, 0.2, 0.1], source: 'doc1'})
CREATE (:Chunk {id: 'k3', text: 'no embedding yet', source: 'doc2'})
CREATE (a:__Entity__:Person {id: 'Alice'}), (b:__Entity__:Person {id: 'Bob'}), (d:Document {id: 'doc1', text: 'Alice met Bob'})
CREATE (a)-[:KNOWS]->(b), (d)-[:MENTIONS]->(a), (d)-[:MENTIONS]->(b)
CREATE (s:Session {id: 's1'})-[:LAST_MESSAGE]->(m2:Message {type: 'ai', content: 'hello Alice'})
CREATE (m1:Message {type: 'human', content: 'hi'})-[:NEXT]->(m2)
;

// fixture: langchain
CREATE (th:Person {name: 'Tom Hanks'}), (rw:Person {name: 'Robin Wright'}), (rz:Person {name: 'Robert Zemeckis'}),
       (rd:Person {name: 'Robert De Niro'}), (ms:Person {name: 'Martin Scorsese'}), (sp:Person {name: 'Steven Spielberg'}),
       (jc:Person {name: 'John Cusack'}), (jt:Person {name: 'John Travolta'}), (jg:Person {name: 'John Goodman'}),
       (fg:Movie {id: '1', title: 'Forrest Gump', released: date('1994-07-06'), imdbRating: 8.8}),
       (ca:Movie {id: '2', title: 'Casino', released: date('1995-11-22'), imdbRating: 8.2}),
       (sl:Movie {id: '3', title: "Schindler's List", released: date('1993-12-15'), imdbRating: 9.0}),
       (bl:Movie {id: '4', title: 'Big Lebowski', released: date('1998-03-06'), imdbRating: 8.1}),
       (co:Genre {name: 'Comedy'}), (ac:Genre {name: 'Action'}), (dr:Genre {name: 'Drama'})
CREATE (th)-[:ACTED_IN]->(fg), (rw)-[:ACTED_IN]->(fg), (rz)-[:DIRECTED]->(fg), (rd)-[:ACTED_IN]->(ca), (ms)-[:DIRECTED]->(ca),
       (sp)-[:DIRECTED]->(sl), (jg)-[:ACTED_IN]->(bl), (jt)-[:ACTED_IN]->(bl), (jc)-[:ACTED_IN]->(bl), (rz)-[:DIRECTED]->(bl),
       (th)-[:ACTED_IN]->(bl), (fg)-[:IN_GENRE]->(co), (fg)-[:IN_GENRE]->(dr), (ca)-[:IN_GENRE]->(dr), (sl)-[:IN_GENRE]->(dr),
       (bl)-[:IN_GENRE]->(co), (bl)-[:IN_GENRE]->(ac), (th)-[:ACTED_IN]->(:Movie {id: '5', title: 'Toy Story', released: date('1995-11-22'), imdbRating: 8.3})-[:IN_GENRE]->(ac)
;

// fixture: llama-index
CREATE VECTOR INDEX entity IF NOT EXISTS FOR (m:__Entity__) ON m.embedding OPTIONS {indexConfig: {`vector.dimensions`: 4, `vector.similarity_function`: 'cosine'}}
;
CREATE (a:__Node__:__Entity__:PERSON {id: 'alice', name: 'alice', embedding: [0.1, 0.2, 0.3, 0.4], triplet_source_id: 'chunk1'})
CREATE (b:__Node__:__Entity__:PERSON {id: 'bob', name: 'bob', embedding: [0.4, 0.3, 0.2, 0.1], triplet_source_id: 'chunk1'})
CREATE (cl:__Node__:__Entity__:ORGANIZATION {id: 'chess club', name: 'chess club', embedding: [0.2, 0.2, 0.2, 0.2]})
CREATE (ch:__Node__:Chunk {id: 'chunk1', text: 'Alice met Bob at the chess club', embedding: [0.1, 0.2, 0.3, 0.4]})
CREATE (a)-[:KNOWS {triplet_source_id: 'chunk1'}]->(b), (b)-[:MEMBER_OF {triplet_source_id: 'chunk1'}]->(cl)
CREATE (ch)-[:MENTIONS]->(a), (ch)-[:MENTIONS]->(b), (ch)-[:MENTIONS]->(cl)
;

// fixture: mem0
CREATE INDEX entity_single IF NOT EXISTS FOR (n:__Entity__) ON (n.user_id)
;
CREATE (a:__Entity__ {name: 'alice', user_id: 'u1', embedding: [0.1, 0.2, 0.3, 0.4], mentions: 2, created: 1767225600000})
CREATE (p:__Entity__ {name: 'pizza', user_id: 'u1', embedding: [0.4, 0.3, 0.2, 0.1], mentions: 1, created: 1767225600000})
CREATE (b:__Entity__ {name: 'bob', user_id: 'u1', embedding: [0.11, 0.2, 0.3, 0.4], mentions: 1, created: 1767225600000})
CREATE (o:__Entity__ {name: 'carol', user_id: 'u2', embedding: [0.1, 0.2, 0.3, 0.4], mentions: 1, created: 1767225600000})
CREATE (a)-[:LIKES {valid: true, mentions: 1, created_at: 1767225600000}]->(p)
CREATE (a)-[:KNOWS {valid: true, mentions: 1, created_at: 1767225600000}]->(b)
CREATE (b)-[:LIKES {valid: false, mentions: 1, created_at: 1767225600000, invalidated_at: datetime('2026-02-01T00:00:00Z')}]->(p)
;

// fixture: graphrag
CREATE (d:__Document__ {id: 'd1', title: 'doc 1'})
CREATE (t:__Chunk__ {id: 't1', text: 'Alice met Bob', n_tokens: 3})-[:PART_OF]->(d)
CREATE (a:__Entity__:Person {id: 'e1', name: 'ALICE', human_readable_id: 1, description: 'a person'})
CREATE (b:__Entity__:Person {id: 'e2', name: 'BOB', human_readable_id: 2, description: 'a person'})
CREATE (t)-[:HAS_ENTITY]->(a), (t)-[:HAS_ENTITY]->(b)
CREATE (a)-[:RELATED {id: 'rel1', rank: 1, weight: 1.0, description: 'they met'}]->(b)
CREATE (c:__Community__ {community: 1, level: 0, title: 'community 1'})
CREATE (a)-[:IN_COMMUNITY]->(c), (b)-[:IN_COMMUNITY]->(c)
;

// fixture: mcp-neo4j
CREATE FULLTEXT INDEX search IF NOT EXISTS FOR (m:Memory) ON EACH [m.name, m.type, m.observations]
;
CREATE (a:Memory:person {name: 'Alice', type: 'person', observations: ['likes coffee', 'works at Acme']})
CREATE (b:Memory:person {name: 'Bob', type: 'person', observations: ['plays chess']})
CREATE (c:Memory:organization {name: 'Acme', type: 'organization', observations: ['a company']})
CREATE (a)-[:KNOWS]->(b), (a)-[:WORKS_AT]->(c)
;

// fixture: neo4j-graphrag-python
CREATE VECTOR INDEX vector IF NOT EXISTS FOR (c:Chunk) ON c.embedding OPTIONS {indexConfig: {`vector.dimensions`: 4, `vector.similarity_function`: 'cosine'}}
;
CREATE FULLTEXT INDEX fulltext IF NOT EXISTS FOR (c:Chunk) ON EACH [c.text]
;
CREATE (k1:Chunk {id: 'k1', text: 'Alice met Bob', embedding: [0.1, 0.2, 0.3, 0.4]})
CREATE (k2:Chunk {id: 'k2', text: 'Bob plays chess', embedding: [0.4, 0.3, 0.2, 0.1]})
CREATE (a:__KGBuilder__:__Entity__:Person {name: 'Alice', __tmp_internal_id: 'x1'})
CREATE (b:__KGBuilder__:__Entity__:Person {name: 'Bob', __tmp_internal_id: 'x2'})
CREATE (a)-[:KNOWS]->(b), (a)-[:FROM_CHUNK]->(k1), (b)-[:FROM_CHUNK]->(k1)
;

// fixture: agent-memory
CREATE VECTOR INDEX entity_embedding_idx IF NOT EXISTS FOR (n:Entity) ON n.embedding OPTIONS {indexConfig: {`vector.dimensions`: 4, `vector.similarity_function`: 'cosine'}}
;
CREATE VECTOR INDEX message_embedding_idx IF NOT EXISTS FOR (n:Message) ON n.embedding OPTIONS {indexConfig: {`vector.dimensions`: 4, `vector.similarity_function`: 'cosine'}}
;
CREATE VECTOR INDEX preference_embedding_idx IF NOT EXISTS FOR (n:Preference) ON n.embedding OPTIONS {indexConfig: {`vector.dimensions`: 4, `vector.similarity_function`: 'cosine'}}
;
CREATE VECTOR INDEX fact_embedding_idx IF NOT EXISTS FOR (n:Fact) ON n.embedding OPTIONS {indexConfig: {`vector.dimensions`: 4, `vector.similarity_function`: 'cosine'}}
;
CREATE VECTOR INDEX task_embedding_idx IF NOT EXISTS FOR (n:ReasoningTrace) ON n.task_embedding OPTIONS {indexConfig: {`vector.dimensions`: 4, `vector.similarity_function`: 'cosine'}}
;
CREATE VECTOR INDEX step_embedding_idx IF NOT EXISTS FOR (n:ReasoningStep) ON n.embedding OPTIONS {indexConfig: {`vector.dimensions`: 4, `vector.similarity_function`: 'cosine'}}
;
CREATE (c:Conversation {id: 'c1', session_id: 's1', title: 'first chat', created_at: datetime('2026-01-01T00:00:00Z'), updated_at: datetime('2026-01-01T00:10:00Z')})
CREATE (m1:Message {id: 'm1', role: 'user', content: 'I am Alice and I like pizza', timestamp: datetime('2026-01-01T00:00:00Z'), embedding: [0.1, 0.2, 0.3, 0.4], metadata: '{}'})
CREATE (m2:Message {id: 'm2', role: 'assistant', content: 'Nice to meet you Alice', timestamp: datetime('2026-01-01T00:01:00Z'), embedding: [0.2, 0.2, 0.3, 0.3], metadata: '{}'})
CREATE (c)-[:HAS_MESSAGE]->(m1), (c)-[:HAS_MESSAGE]->(m2), (c)-[:FIRST_MESSAGE]->(m1), (m1)-[:NEXT_MESSAGE]->(m2)
CREATE (a:Entity:Person {id: 'e1', name: 'Alice', type: 'PERSON', subtype: 'INDIVIDUAL', name_key: 'alice', surface_keys: '|alice|', aliases: [], embedding: [0.1, 0.2, 0.3, 0.4], confidence: 0.9, created_at: datetime('2026-01-01T00:00:00Z'), location: point({latitude: 52.37, longitude: 4.9})})
CREATE (b:Entity:Object {id: 'e2', name: 'pizza', type: 'OBJECT', name_key: 'pizza', surface_keys: '|pizza|', aliases: [], embedding: [0.4, 0.3, 0.2, 0.1], confidence: 0.8, created_at: datetime('2026-01-01T00:00:00Z')})
CREATE (m1)-[:MENTIONS {confidence: 0.9, start_pos: 5, end_pos: 10}]->(a), (m1)-[:MENTIONS {confidence: 0.8, start_pos: 22, end_pos: 27}]->(b)
CREATE (a)-[:RELATED_TO {relation_type: 'LIKES', confidence: 0.8, created_at: datetime('2026-01-01T00:00:00Z')}]->(b)
CREATE (p:Preference {id: 'p1', category: 'food', preference: 'likes pizza', context: 'chat', confidence: 0.9, embedding: [0.4, 0.3, 0.2, 0.1], created_at: datetime('2026-01-01T00:00:00Z')})
CREATE (f:Fact {id: 'f1', subject: 'Alice', predicate: 'likes', object: 'pizza', confidence: 0.9, embedding: [0.4, 0.3, 0.2, 0.1], created_at: datetime('2026-01-01T00:00:00Z')})
CREATE (t:ReasoningTrace {id: 't1', session_id: 's1', task: 'answer a question', task_embedding: [0.1, 0.2, 0.3, 0.4], success: true, outcome: 'answered', started_at: datetime('2026-01-01T00:02:00Z'), completed_at: datetime('2026-01-01T00:03:00Z')})
CREATE (st:ReasoningStep {id: 'st1', step_number: 1, thought: 'look up Alice', action: 'search', embedding: [0.1, 0.2, 0.3, 0.4]})
CREATE (tc:ToolCall {id: 'tc1', tool_name: 'search', arguments: '{}', result: 'Alice', status: 'success', duration_ms: 12})
CREATE (tl:Tool {name: 'search', total_calls: 1, successful_calls: 1, failed_calls: 0, total_duration_ms: 12})
CREATE (t)-[:HAS_STEP]->(st), (st)-[:USES_TOOL]->(tc), (tc)-[:INSTANCE_OF]->(tl), (c)-[:HAS_TRACE]->(t)
;

// fixture: agent
CREATE INDEX memory_id IF NOT EXISTS FOR (m:Memory) ON (m.id)
;
CREATE VECTOR INDEX memory_embedding IF NOT EXISTS FOR (m:Memory) ON m.embedding OPTIONS {indexConfig: {`vector.dimensions`: 4, `vector.similarity_function`: 'cosine'}}
;
CREATE (u:User {id: 'u1', name: 'Taylor'})
CREATE (al:Person {name: 'Alice', role: 'manager'}), (bo:Person {name: 'Bob', role: 'engineer'}), (ca:Person {name: 'Carol'}), (da:Person {name: 'Dan', role: 'designer'})
CREATE (tf:Topic {name: 'food'}), (tw:Topic {name: 'work'}), (tc:Topic {name: 'chess'}), (tt:Topic {name: 'travel'})
CREATE (m1:Memory {id: 'mem1', text: 'Taylor prefers vegetarian food', kind: 'preference', importance: 5, created_at: datetime('2026-03-01T09:00:00Z'), embedding: [0.9, 0.1, 0.0, 0.0]})
CREATE (m2:Memory {id: 'mem2', text: 'Alice is Taylor\'s manager', kind: 'fact', importance: 4, created_at: datetime('2026-03-02T09:00:00Z'), embedding: [0.1, 0.9, 0.0, 0.0]})
CREATE (m3:Memory {id: 'mem3', text: 'Bob and Taylor play chess on Fridays', kind: 'event', importance: 2, created_at: datetime('2026-03-05T18:00:00Z'), embedding: [0.0, 0.1, 0.9, 0.0]})
CREATE (m4:Memory {id: 'mem4', text: 'Project deadline moved to April', kind: 'fact', importance: 3, created_at: datetime('2026-03-07T12:00:00Z'), embedding: [0.0, 0.8, 0.2, 0.0]})
CREATE (u)-[:REMEMBERS]->(m1), (u)-[:REMEMBERS]->(m2), (u)-[:REMEMBERS]->(m3), (u)-[:REMEMBERS]->(m4)
CREATE (m1)-[:ABOUT]->(tf), (m2)-[:ABOUT]->(tw), (m3)-[:ABOUT]->(tc), (m4)-[:ABOUT]->(tw)
CREATE (m2)-[:MENTIONS]->(al), (m3)-[:MENTIONS]->(bo)
CREATE (u)-[:KNOWS {since: date('2024-05-01')}]->(al), (u)-[:KNOWS {since: date('2025-09-01')}]->(bo)
CREATE (al)-[:KNOWS]->(ca), (bo)-[:KNOWS]->(da), (ca)-[:KNOWS]->(da)
CREATE (u)-[:PREFERS {strength: 0.9}]->(tf), (u)-[:PREFERS {strength: 0.4}]->(tc)
CREATE (s:Session {id: 'sess1', started_at: datetime('2026-03-07T12:00:00Z')})
CREATE (x1:Message {id: 'msg1', role: 'user', content: 'When is the deadline?', ts: datetime('2026-03-07T12:00:00Z')})
CREATE (x2:Message {id: 'msg2', role: 'assistant', content: 'It moved to April.', ts: datetime('2026-03-07T12:00:05Z')})
CREATE (x3:Message {id: 'msg3', role: 'user', content: 'Thanks, remind me next week.', ts: datetime('2026-03-07T12:00:20Z')})
CREATE (u)-[:HAS_SESSION]->(s), (s)-[:HAS_MESSAGE]->(x1), (s)-[:HAS_MESSAGE]->(x2), (s)-[:HAS_MESSAGE]->(x3)
CREATE (x1)-[:NEXT]->(x2), (x2)-[:NEXT]->(x3)
;
