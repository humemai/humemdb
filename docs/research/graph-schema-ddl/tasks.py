"""Five graph tasks. Each spec: node labels with (property, type family) and a key,
relationship types with endpoints and properties. Type families: int, str, date (any temporal or epoch int)."""
TASKS = {
 "people": {
  "text": "People and cities. A Person has an integer id (unique, identifies the person), a text name and an integer birth_year. A City has an integer id (unique), a text name and an integer population. A Person LIVES_IN one City, and a Person KNOWS another Person, with a date `since` on KNOWS.",
  "nodes": {"Person": {"props": {"id": "int", "name": "str", "birth_year": "int"}, "key": ["id"]},
            "City": {"props": {"id": "int", "name": "str", "population": "int"}, "key": ["id"]}},
  "rels": {"LIVES_IN": ("Person", "City", {}), "KNOWS": ("Person", "Person", {"since": "date"})}},
 "documents": {
  "text": "Documents. A Document has a text uuid (unique, identifies the document), a text title and a timestamp created_at. An Author has an integer id (unique) and a text name. A Tag has a text label (unique). An Author WROTE a Document. A Document is TAGGED with a Tag, with an integer weight on TAGGED.",
  "nodes": {"Document": {"props": {"uuid": "str", "title": "str", "created_at": "date"}, "key": ["uuid"]},
            "Author": {"props": {"id": "int", "name": "str"}, "key": ["id"]},
            "Tag": {"props": {"label": "str"}, "key": ["label"]}},
  "rels": {"WROTE": ("Author", "Document", {}), "TAGGED": ("Document", "Tag", {"weight": "int"})}},
 "memories": {
  "text": "Agent memory. A Memory has a text id (unique), a text content and a timestamp observed_at. An Entity has a text name (unique) and a text kind. A Memory MENTIONS an Entity, with a float confidence on MENTIONS. A Memory FOLLOWS another Memory (the previous one in time).",
  "nodes": {"Memory": {"props": {"id": "str", "content": "str", "observed_at": "date"}, "key": ["id"]},
            "Entity": {"props": {"name": "str", "kind": "str"}, "key": ["name"]}},
  "rels": {"MENTIONS": ("Memory", "Entity", {"confidence": "float"}), "FOLLOWS": ("Memory", "Memory", {})}},
 "shop": {
  "text": "A shop. A Customer has an integer id (unique), a text email and a date joined. A Product has a text sku (unique), a text title and a float price. An Order has an integer number (unique) and a timestamp placed_at. A Customer PLACED an Order. An Order CONTAINS a Product, with an integer quantity on CONTAINS.",
  "nodes": {"Customer": {"props": {"id": "int", "email": "str", "joined": "date"}, "key": ["id"]},
            "Product": {"props": {"sku": "str", "title": "str", "price": "float"}, "key": ["sku"]},
            "Order": {"props": {"number": "int", "placed_at": "date"}, "key": ["number"]}},
  "rels": {"PLACED": ("Customer", "Order", {}), "CONTAINS": ("Order", "Product", {"quantity": "int"})}},
 "projects": {
  "text": "Projects. A Employee has a text login (unique), a text full_name. A Project has an integer id (unique), a text name and a boolean active. A Team has a text name (unique). An Employee MEMBER_OF a Team, with a date since on MEMBER_OF. A Team OWNS a Project.",
  "nodes": {"Employee": {"props": {"login": "str", "full_name": "str"}, "key": ["login"]},
            "Project": {"props": {"id": "int", "name": "str", "active": "bool"}, "key": ["id"]},
            "Team": {"props": {"name": "str"}, "key": ["name"]}},
  "rels": {"MEMBER_OF": ("Employee", "Team", {"since": "date"}), "OWNS": ("Team", "Project", {})}},
}

# the prompt says "a date joined" without naming the property: both spellings are accepted
PROP_ALIASES = {"joined": ("date_joined",)}
