"""Install the langgraph extra and langgraph-test group to exercise the optional adapters."""

import asyncio
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from typing import TypedDict

import pytest

import humemdb

pytest.importorskip("langgraph.checkpoint.conformance")
from langgraph.checkpoint.base import empty_checkpoint
from langgraph.checkpoint.conformance import checkpointer_test, validate
from langgraph.checkpoint.sqlite import SqliteSaver
from langgraph.graph import START, StateGraph
from langgraph.runtime import Runtime
from langgraph.store.base import GetOp, InvalidNamespaceError, PutOp, SearchOp
from langgraph.store.sqlite import SqliteStore
from langgraph.types import Command, interrupt

from humemdb.langgraph import HumemDBSaver, HumemDBStore


@pytest.mark.parametrize("memory", [False, True])
def test_conformance(tmp_path, memory):
    @checkpointer_test(name="HumemDB")
    async def factory():
        with HumemDBSaver(":memory:" if memory else tmp_path / "graph.db") as saver:
            yield saver

    report = asyncio.run(validate(factory))
    assert report.passed_all_base() and report.passed_all(), report.to_dict()


class State(TypedDict):
    name: str
    reply: str


def remember(state: State, runtime: Runtime):
    food = interrupt("Favourite food?")
    runtime.store.put(("people",), state["name"], {"food": food})
    return {"reply": food}


def recall(state: State, runtime: Runtime):
    return {"reply": runtime.store.get(("people",), state["name"]).value["food"]}


def _agent(path, saver_factory, store_factory):
    graph = StateGraph(State)
    graph.add_node(remember)
    graph.add_edge(START, "remember")
    config = {"configurable": {"thread_id": "first"}}
    with saver_factory(path) as saver, store_factory(path) as store:
        app = graph.compile(checkpointer=saver, store=store)
        question = app.invoke({"name": "Ada"}, config)["__interrupt__"][0].value
    with saver_factory(path) as saver, store_factory(path) as store:
        app = graph.compile(checkpointer=saver, store=store)
        answer = app.invoke(Command(resume="pears"), config)["reply"]
        history = [snapshot.values for snapshot in app.get_state_history(config)]
    with saver_factory(path) as saver, store_factory(path) as store:
        other = StateGraph(State).add_node(recall).add_edge(START, "recall").compile(checkpointer=saver, store=store)
        result = other.invoke({"name": "Ada"}, {"configurable": {"thread_id": "second"}})
        return question, answer, history, result["reply"], saver.get(config)["channel_values"]["reply"]


def test_same_agent_as_langgraph_sqlite(tmp_path):
    actual = _agent(str(tmp_path / "agent.db"), HumemDBSaver, HumemDBStore)
    expected = _agent(str(tmp_path / "reference.db"), SqliteSaver.from_conn_string, SqliteStore.from_conn_string)
    assert actual == expected
    assert actual[:2] == ("Favourite food?", "pears")
    assert actual[3:] == ("pears", "pears")


def test_threads_and_async(tmp_path):
    path = tmp_path / "agent.db"
    with HumemDBSaver(path) as saver, HumemDBStore(path) as store:

        def save(key):
            config = {"configurable": {"thread_id": key}}
            stored = saver.put(config, empty_checkpoint(), {}, {})
            saver.put_writes(stored, [("value", key)], "task")
            store.put(("shared",), key, {"key": key})
            return saver.get_tuple(config).pending_writes[0][2]

        async def read(key):
            item = await store.aget(("shared",), key)
            assert item.value == {"key": key}
            await saver.adelete_thread(key)
            assert await saver.aget({"configurable": {"thread_id": key}}) is None

        async def run():
            keys = [str(i) for i in range(12)]
            with ThreadPoolExecutor(4) as pool:
                assert list(pool.map(save, keys)) == keys
            await asyncio.gather(*(read(key) for key in keys))

        asyncio.run(run())


def test_store(tmp_path):
    path = tmp_path / "facts.db"
    ns = ("users", "a%_")
    with HumemDBStore(path) as store:
        for i, label in enumerate(["red", "blue", "blue sky", "blue sea"]):
            store.put(ns + ("facts",), str(i), {"text": label, "details": {"n": i}})
        store.put(("users", "a%_other", "facts"), "x", {"text": "blue"})
        assert store.list_namespaces(prefix=("users", "*"), suffix=("facts",), max_depth=2) == [
            ns,
            ("users", "a%_other"),
        ]
        assert store.list_namespaces(max_depth=1) == [("users",)]
        assert len(store.search(ns, query="(blue)?")) == 3
        assert store.search(ns, query="!!!") == []
        assert [m.key for m in store.search(ns, filter={"details": {"n": {"$gt": 0, "$lte": 2}}}, offset=1)] == ["1"]
        assert {m.key for m in store.search(ns, filter={"details": {"n": {"$ne": 2, "$gte": 1, "$lt": 4}}})} == {
            "1",
            "3",
        }
        item_ns = ns + ("facts",)
        first = store.get(item_ns, "1")
        store.put(item_ns, "1", {"text": "lemon"})
        assert store.get(item_ns, "1").created_at == first.created_at
        assert len(store.search(ns, query="blue")) == 2
        with pytest.raises(InvalidNamespaceError):
            store.batch([GetOp(("users.a%_.facts",), "1")])
        with pytest.raises(ValueError):
            store.batch([PutOp(ns, "test", {"ok": True}), PutOp(ns, "bad", {"bad": float("nan")})])
        assert store.get(ns, "test") is None
    with HumemDBStore(path) as store:
        assert store.search((), query="lemon")[0].key == "1"
        store.delete(item_ns, "1")
        assert store.search((), query="lemon") == []


def embed(texts):
    return [[1.0, 0.0] if "fruit" in t else [0.0, 1.0] for t in texts]


def test_vectors(tmp_path):
    path = tmp_path / "items.db"
    index = {"embed": embed, "dims": 2, "fields": ["tags[*]"]}
    ns = ("catalogue",)
    with HumemDBStore(path, index=index) as store:
        store.put(ns, "hammer", {"tags": ["tool"]})
        store.put(ns, "apple", {"tags": ["food", "fruit"]})
        store.put(ns, "pear", {"kind": "fruit"}, index=["kind"])
        top = store.search(ns, query="fruit", limit=2)
        assert {m.key for m in top} == {"pear", "apple"}
        assert all(m.score == pytest.approx(1) for m in top)
        store.put(ns, "pear", {"kind": "fruit"}, index=False)
        store.delete(ns, "apple")
        assert [m.score for m in store.search(ns, query="fruit")] == [0.0, None]
    with closing(humemdb.connect(path)) as db:
        assert db.execute("SELECT count(*) FROM langgraph_vectors").fetchone() == (1,)


def test_async_embeddings():
    async def async_embed(texts):
        return embed(texts)

    async def run():
        with HumemDBStore(":memory:", index={"embed": async_embed, "dims": 2}) as store:
            await store.aput(("a",), "one", {"text": "fruit"})
            assert (await store.asearch((), query="fruit"))[0].score == pytest.approx(1.0)
            await store.adelete(("a",), "one")
            assert await store.alist_namespaces() == []

    asyncio.run(run())


def test_expiry(tmp_path, monkeypatch):
    from humemdb.langgraph import store as module
    from types import SimpleNamespace

    now = 100
    monkeypatch.setattr(module, "time", SimpleNamespace(time=lambda: now))
    path = tmp_path / "expire.db"
    with HumemDBStore(path, index={"embed": embed, "dims": 2}, ttl={"default_ttl": 1}) as store:
        for key in ("a", "b", "c"):
            store.put((key,), key, {"text": "fruit"})
        now += 45
        assert store.get(("a",), "a", refresh_ttl=False)
        assert store.get(("b",), "b")
        assert store.batch([SearchOp(("c",), query="fruit", refresh_ttl=True)])[0]
        now += 16
        assert store.list_namespaces() == [("b",), ("c",)]
        now += 45
        assert store.search(()) == []
    with closing(humemdb.connect(path)) as db:
        for table in ("langgraph_fts", "langgraph_vectors", "langgraph_store"):
            assert db.execute(f"SELECT count(*) FROM {table}").fetchone() == (0,)


def test_replacement_and_validation():
    with HumemDBStore(":memory:") as store:
        ns = ("profile",)
        store.put(ns, "p", {"text": "public"})
        store.put(ns, "p", {"text": "private"}, index=False)
        assert not store.search((), query="public private")
        assert store.get(ns, "p").value == {"text": "private"}
        with pytest.raises(InvalidNamespaceError):
            store.batch([PutOp((), "p", {})])
        with pytest.raises(ValueError):
            store.put(ns, "p", {}, ttl=float("nan"))
    with HumemDBStore(":memory:", index={"embed": embed, "dims": 3}) as store:
        with pytest.raises(ValueError, match="dimensions"):
            store.put(ns, "p", {"text": "short"})
        assert store.get(ns, "p") is None


def test_pending_write_retries(tmp_path):
    with HumemDBSaver(tmp_path / "writes.db") as saver:
        config = saver.put({"configurable": {"thread_id": "run"}}, empty_checkpoint(), {}, {})
        for value in (b"first", b"second"):
            saver.put_writes(config, [("body", value), ("__error__", value)], "worker")
        assert saver.get_tuple(config).pending_writes == [
            ("worker", "__error__", b"second"),
            ("worker", "body", b"first"),
        ]


def test_store_edge_cases():
    from types import MappingProxyType

    ns = ("notes",)
    with HumemDBStore(":memory:") as store:
        store.put(ns, "a", {"text": "first\nsecond\tthird", "details": 5})
        store.put(ns, "b", {"tags": ["a", "b"], "n": [1, 2], "details": {"x": True}})
        for word in ("second", "third"):
            assert [r.key for r in store.search(ns, query=word)] == ["a"]
        store.put(ns, "c", MappingProxyType({"text": "other"}))
        for condition in ({"details": {}}, {"tags": ("a", "b")}, {"n": [{"$gt": 0}, 2]}):
            assert [r.key for r in store.search(ns, filter=condition)] == ["b"]
        store.delete(("langgraph",), "x")
        store.delete((), "x")
        assert store.get(ns, "c").value == {"text": "other"}


def test_file_snapshot(tmp_path):
    path = tmp_path / "read.db"
    with HumemDBSaver(path) as saver, closing(humemdb.connect(path)) as db:
        config = {"configurable": {"thread_id": "first", "checkpoint_id": ""}}
        checkpoint = empty_checkpoint()
        saved = saver.put(config, checkpoint, {}, {})
        with db.transaction():
            assert saver.get_tuple(saved).checkpoint["id"] == checkpoint["id"]
            assert saver.get_tuple(config).parent_config is None
            assert len(list(saver.list(config, filter={"absent": None}))) == 1


def test_limits_never_return_partial_state(tmp_path):
    path = tmp_path / "limited.db"
    with HumemDBSaver(path) as saver, HumemDBStore(path) as store, closing(humemdb.connect(path)) as db:
        cfg = saver.put({"configurable": {"thread_id": "job", "checkpoint_ns": None}}, empty_checkpoint(), {}, {})
        saver.put_writes(cfg, [("x", 1), ("y", 2)], "task")
        for key in ("first", "second"):
            store.put(("a",), key, {"key": key}, ttl=10)
        db.execute("UPDATE langgraph_store SET expires_at=0")
        with humemdb.limits(max_rows=1):
            with pytest.raises(humemdb.OperationalError, match="truncated"):
                saver.get_tuple(cfg)
            with pytest.raises(humemdb.OperationalError, match="truncated"):
                store.search(())
        assert db.execute("SELECT count(*) FROM langgraph_store").fetchone() == (2,)
        assert len(saver.get_tuple(cfg).pending_writes) == 2
        assert not store.search(())
        assert db.execute("SELECT count(*) FROM langgraph_fts").fetchone() == (0,)


def test_shared_database(tmp_path):
    path = tmp_path / "shared.db"
    with HumemDBSaver(path) as saver, HumemDBStore(path) as store, closing(humemdb.connect(path)) as db:
        cfg = saver.put({"configurable": {"thread_id": "job"}}, empty_checkpoint(), {"tags": ("a",)}, {})
        store.put(("a",), "first", {"vegan": True, "tags": ["a"]})
        with db.transaction():
            assert store.get(("a",), "first").value["vegan"]
            assert store.search((), query="true", filter={"tags": {"$eq": ("a",)}})[0].key == "first"
        db.execute("CREATE TEMP TABLE scratch(x)")
        assert len(list(saver.list(cfg, filter={"tags": ("a",)}))) == 1
        assert store.list_namespaces() == [("a",)]
        with pytest.raises(ValueError):
            store.search(("unknown",), filter={"bad": {"$in": []}})
        with pytest.raises(ValueError):
            store.search((), offset=-1)
        with pytest.raises(ValueError):
            list(saver.list(None, limit=-1))


@pytest.mark.parametrize("expire", [False, True])
def test_delete_indexes_without_foreign_keys(tmp_path, expire):
    path = tmp_path / "vectors.db"
    with HumemDBStore(path, index={"dims": 2, "embed": embed}) as store, closing(humemdb.connect(path)) as db:
        ns = ("catalogue",)
        store.put(ns, "keep", {"text": "fruit"})
        store.put(ns, "remove", {"text": "tool"}, ttl=1)
        db.execute("PRAGMA foreign_keys=OFF")
        assert db.execute("PRAGMA foreign_keys").fetchone() == (0,)
        if expire:
            db.execute("UPDATE langgraph_store SET expires_at=0 WHERE key='remove'")
        else:
            store.delete(ns, "remove")
        assert [x.key for x in store.search(ns, query="fruit")] == ["keep"]
        for table in ("langgraph_vectors", "langgraph_fts"):
            assert db.execute(f"SELECT count(*) FROM {table}").fetchone() == (1,)


def test_literal_fields_and_range_filters():
    ns = ("m",)
    with HumemDBStore(":memory:") as store:
        store.put(ns, "a", {"price": "5", "schema": {"$ref": "#/x"}, "$ref": "#/x", "$eq": 1})
        for condition in (
            {"$ref": "#/x"},
            {"$eq": 1},
            {"schema": {"$eq": {"$ref": "#/x"}}},
            {"price": {"$gt": 3, "$lt": "10", "$gte": 5, "$lte": "5"}},
        ):
            assert [x.key for x in store.search(ns, filter=condition)] == ["a"]
        assert not store.search(ns, filter={"schema": {"$ne": {"$ref": "#/x"}}})
        assert not store.search(ns, filter={"price": {"$eq": 5}})
        with pytest.raises(UnicodeEncodeError):
            store.batch([PutOp(ns, "ok", {"t": "x"}), PutOp(ns, "bad", {"t": "\ud800"})])
        assert store.get(ns, "ok") is None


def test_filter_operands_and_decimal_context():
    from decimal import Decimal, ExtendedContext, localcontext

    ns = ("notes",)
    with HumemDBStore(":memory:") as store, localcontext(ExtendedContext):
        store.put(
            ns, "a", {"date": "2024-05-01", "name": "Nan", "price": "5", "count": 2, "code": "2024_05", "city": "Inf"}
        )
        for condition in (
            {"name": {"$gte": "Nan"}},
            {"city": {"$lt": "Infinity"}},
            {"code": {"$gte": "2023_12_31"}},
            {"price": {"$lt": 10**5000}},
            {"price": {"$lt": float("inf")}},
            {"date": {"$gte": "2024-01-01"}},
            {"count": {"$gt": Decimal("1")}},
        ):
            assert [x.key for x in store.search(ns, filter=condition)] == ["a"]


def test_full_text_preserves_large_json_numbers():
    with HumemDBStore(":memory:") as store:
        store.put(("a",), "k", {"history": [{"account": 12345678901234567890}, True, None]})
        assert [item.key for item in store.search(("a",), query="12345678901234567890")] == ["k"]


def test_deep_text_keeps_word_order():
    from humemdb.langgraph.store import _terms

    value = {"first": "a", "rest": ["b", "c"]}
    for _ in range(1500):
        value = [value]
    assert list(_terms(value)) == ["a", "b", "c"]
