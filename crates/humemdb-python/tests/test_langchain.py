"""Run with the langchain extra and langchain-test dependency group."""

import asyncio

import pytest

import humemdb

pytest.importorskip("langchain_tests")
from langchain_core.embeddings import Embeddings
from langchain_tests.integration_tests.vectorstores import VectorStoreIntegrationTests

from humemdb.langchain import HumemDBVectorStore


class TestHumemDB(VectorStoreIntegrationTests):
    @pytest.fixture
    def vectorstore(self, tmp_path):
        with HumemDBVectorStore(tmp_path / "store.db", embedding=self.get_embeddings()) as store:
            yield store


class Drinks(Embeddings):
    def embed_documents(self, texts):
        return [self.embed_query(t) for t in texts]

    def embed_query(self, text):
        return [1.0, 0.0] if "tea" in text else [0.0, 1.0]


def test_filtered_search(tmp_path):
    db = tmp_path / "store.db"
    with HumemDBVectorStore(db, embedding=Drinks()) as store:
        store.add_texts(
            ["tea"] * 220 + ["juice", "milk"],
            [{"a.b": True}] * 220 + [{"a.b": 1, "other": None}, {"a.b": "1"}],
        )
        for value, expected in [(1, "juice"), ("1", "milk"), (True, "tea")]:
            docs = store.similarity_search("tea", k=1, filter={"a.b": value})
            assert [d.page_content for d in docs] == [expected]
        assert [d.page_content for d in store.hybrid_search("tea", filter={"a.b": 1, "other": None})] == ["juice"]
        assert not store.similarity_search("tea", filter={"absent": None})
        assert not store.similarity_search("tea", filter={"' OR 1 --": "one"})
        with pytest.raises(ValueError):
            store.similarity_search("tea", filter={"nested": {"a": 1}})
        assert not store.similarity_search("tea", k=0)
        with pytest.raises(ValueError):
            store.similarity_search("tea", k=-1)


def test_persistence_and_indexes(tmp_path):
    db = tmp_path / "store.db"
    with HumemDBVectorStore.from_texts(["tea", "milk"], Drinks(), ids=["a", "b"], database=db) as store:
        store.add_texts(["coffee"], ids=["a"])
        store.delete([])
        with pytest.raises((ValueError, humemdb.Error)):
            store.add_embeddings([[1, 0], [1]], [{"data": "tea"}, {"data": "bad"}], ids=["a", "c"])
        with pytest.raises(ValueError):
            store.add_texts(["tea", "milk"], ids=["short"])
        assert [doc.page_content for doc in store.get_by_ids(["a", "b", "c"])] == ["coffee", "milk"]
    with humemdb.connect(db) as dbconn:
        assert dbconn.execute("SELECT content FROM langchain_fts ORDER BY rowid").fetchall() == [("coffee",), ("milk",)]
        assert (
            dbconn.cypher("MATCH (d:langchain_documents {document_id:'a'}) RETURN d.content AS s").single()["s"]
            == "coffee"
        )
    with HumemDBVectorStore(db, embedding=Drinks()) as store:
        assert store.as_retriever(search_kwargs={"k": 1}).invoke("coffee")[0].id in ("a", "b")
        store.delete()
        assert store.hybrid_search("coffee") == []
    with humemdb.connect(db) as dbconn:
        assert dbconn.execute("SELECT count(*) FROM langchain_fts").fetchone() == (0,)


def test_hybrid():
    with HumemDBVectorStore(":memory:", embedding=Drinks()) as store:
        store.add_embeddings(
            [[1, 0], [1, 0.1], [0, 1]], [{"data": "green"}, {"data": "tea"}, {"data": "tea cup"}], ["a", "b", "c"]
        )
        assert [d.id for d in store.similarity_search("tea", k=2)] == ["a", "b"]
        assert [d.id for d in asyncio.run(store.ahybrid_search("tea", k=2))] == ["b", "a"]
        assert len(store.hybrid_search('" OR !', k=2)) == 2
        assert [d.id for d in store.hybrid_search("", k=1)] == ["c"]
        with pytest.raises(ValueError):
            store.add_embeddings([[float("inf"), 0]])
        with pytest.raises(ValueError):
            store.add_embeddings([[]])


def test_mem0():
    pytest.importorskip("langchain_community")
    provider = pytest.importorskip("mem0.vector_stores.langchain")
    with HumemDBVectorStore(":memory:", embedding=Drinks()) as store:
        client = provider.Langchain(client=store)
        client.insert(
            [[1, 0], [-1, 0]], [{"data": "first", "user_id": "a"}, {"data": "second", "user_id": "b"}], ["a", "b"]
        )
        assert client.get("a").payload["data"] == "first"
        results = client.search("tea", [1, 0], filters={"user_id": "b"})
        assert [(d.id, d.score) for d in results] == [("b", 0.0)]
        client.update("b", [1, 0], {"data": "new"})
        assert client.get("b").payload["data"] == "new"
        client.delete("a")
        assert client.get("a") is None
        client.reset()
        assert store.similarity_search("tea") == []


def test_literal_json_numbers_and_keys():
    with HumemDBVectorStore(":memory:", embedding=Drinks()) as store:
        store.add_embeddings([[1, 0]], (m for m in [{"data": "tea", "n": -(2**63) - 1}]))
        assert not store.similarity_search("tea", filter={"n": -(2**63)})
        store.add_texts(["coffee"], [{"n": -(2**63)}])
        assert [d.page_content for d in store.similarity_search("tea", filter={"n": -(2**63)})] == ["coffee"]
        with pytest.raises(ValueError, match="keys"):
            store.add_texts(["tea"], [{"nested": [{1: "one", "1": "two"}]}])
        nested = []
        for _ in range(1001):
            nested = [nested]
        with pytest.raises((RecursionError, humemdb.Error)):
            store.add_texts(["tea"], [{"nested": nested}])
        assert len(store.similarity_search("tea", filter={"data": "tea"})) == 1


def test_async_embeddings():
    class AsyncOnly(Embeddings):
        def embed_documents(self, texts):
            raise AssertionError

        def embed_query(self, query):
            raise AssertionError

        async def aembed_documents(self, texts):
            return Drinks().embed_documents(texts)

        async def aembed_query(self, query):
            return Drinks().embed_query(query)

    async def run():
        with await HumemDBVectorStore.afrom_texts(["coffee", "tea"], AsyncOnly()) as store:
            assert (await store.ahybrid_search("tea", k=1))[0].page_content == "tea"

    asyncio.run(run())


def test_indexing_and_lazy_ids():
    from langchain_core.documents import Document
    from langchain_core.indexing import InMemoryRecordManager, aindex, index

    with HumemDBVectorStore(":memory:", embedding=Drinks()) as store:
        records = InMemoryRecordManager(namespace="test")
        records.create_schema()
        options = {"batch_size": 2, "key_encoder": "sha256"}
        assert index([Document(page_content="tea")], records, store, **options)["num_added"] == 1
        assert asyncio.run(aindex([Document(page_content="milk")], records, store, **options))["num_added"] == 1
        assert store.get_by_ids(doc.id for doc in store.similarity_search("tea", k=1))[0].page_content == "tea"
        store.delete(doc.id for doc in store.similarity_search("milk", k=1))
        assert [doc.page_content for doc in store.similarity_search("milk")] == ["tea"]
