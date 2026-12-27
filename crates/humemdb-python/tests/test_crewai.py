"""Install the crewai extra for the storage contract and the offline crew comparison."""

import asyncio
from datetime import UTC, datetime, timedelta, timezone

import pytest

import humemdb

pytest.importorskip("crewai")
from crewai import Agent, BaseLLM, Crew, Task
from crewai.memory import Memory
from crewai.memory.analyze import ExtractedMemories, MemoryAnalysis
from crewai.memory.storage.lancedb_storage import LanceDBStorage
from humemdb.crewai import HumemDBStorage
from crewai.memory.storage.backend import EmbeddingDimensionMismatchError, StorageBackend
from crewai.memory.types import MemoryRecord


def embed(texts):
    return [[1.0, 0.0] if "tea" in text.lower() else [0.0, 1.0] for text in texts]


class LocalLLM(BaseLLM):
    def supports_function_calling(self):
        return True

    def call(self, messages, *args, response_model=None, **kwargs):
        if response_model is ExtractedMemories:
            return ExtractedMemories(memories=["Ada drinks tea"])
        if response_model is MemoryAnalysis:
            return MemoryAnalysis(suggested_scope="/people/ada", categories=["drink"], importance=0.8)
        return "Final Answer: Ada drinks tea"


def run_crew(storage):
    llm = LocalLLM(model="local")
    memory = Memory(storage=storage, llm=llm, embedder=embed)
    try:
        agent = Agent(role="Clerk", goal="Record orders", backstory="Cafe clerk", llm=llm)
        task = Task(description="Record Ada's tea order", expected_output="The order", agent=agent)
        crew = Crew(agents=[agent], tasks=[task], memory=memory)
        crew.kickoff()
        matches = memory.recall("tea", categories=["drink"], depth="shallow")
        return [(m.record.content, m.record.scope, m.record.categories) for m in matches]
    finally:
        memory.close()


def test_crew_matches_lancedb(tmp_path):
    expected = run_crew(LanceDBStorage(path=str(tmp_path / "lance")))
    assert expected == [("Ada drinks tea", "/people/ada", ["drink"])]
    assert run_crew(HumemDBStorage(tmp_path / "crew.db")) == expected


def test_record_lifecycle(tmp_path):
    path = tmp_path / "memory.db"
    day = datetime(2026, 1, 1, 12)
    record = MemoryRecord(
        content="Ada likes tea",
        scope="/team/alpha",
        categories=["drink", "order"],
        metadata={"ticket": "ABC-1", "priority": 2},
        importance=0.9,
        source="user-42",
        private=True,
        embedding=[1, 0],
        created_at=day,
        last_accessed=day,
    )
    other = MemoryRecord(content="coffee", scope="/team", embedding=[0, 1], created_at=day + timedelta(days=1))
    with HumemDBStorage(path) as storage:
        assert isinstance(storage, StorageBackend)
        assert storage.count() == 0
        assert storage.list_records() == []
        assert storage.get_record(record.id) is None
        storage.save([other, record])
    with HumemDBStorage(path) as storage:
        assert storage.get_record(record.id) == record
        assert storage.list_records("/team", limit=1, offset=1) == [record]
        assert storage.list_records("/team", offset=2) == []
        assert storage.count("/team/alpha") == 1
        assert storage.list_scopes() == ["/team"]
        assert storage.list_scopes("/team/") == ["/team/alpha"]
        assert storage.list_categories("/team") == {"drink": 1, "order": 1}
        info = storage.get_scope_info("/team")
        assert info.record_count == 2
        assert info.categories == ["drink", "order"]
        assert info.oldest_record == day
        assert info.newest_record == other.created_at
        assert info.child_scopes == ["/team/alpha"]
        updated = record.model_copy(update={"content": "coffee", "embedding": [0, 1], "categories": ["drink"]})
        storage.update(updated)
        assert storage.get_record(record.id) == updated
        assert storage.get_record(other.id) == other
        assert storage.count() == 2
        assert storage.search([0, 1], categories=["drink"]) == [(updated, 1.0)]
        storage.reset("/team/alpha")
        assert storage.list_records() == [other]
        storage.reset()
        assert storage.count() == 0


def test_score_matches_lancedb(tmp_path):
    records = [
        MemoryRecord(content="tea", embedding=[1, 0]),
        MemoryRecord(content="coffee", embedding=[0, 1]),
    ]
    lance = LanceDBStorage(path=str(tmp_path / "lance"))
    lance.save(records)
    expected = lance.search([1, 0])
    with HumemDBStorage(":memory:") as storage:
        storage.save(records)
        matches = storage.search([1, 0])
        assert [r.id for r, _ in matches] == [r.id for r, _ in expected]
        assert [score for _, score in matches] == pytest.approx([score for _, score in expected])
        assert storage.search([1, 0], min_score=0.5) == [(records[0], 1)]
        assert storage.search([1, 0], min_score=1 / 3) == matches
        assert storage.search([1, 0], min_score=0.334) == [(records[0], 1)]


def test_reset_only_clears_the_scope_and_its_descendants():
    with HumemDBStorage(":memory:") as storage:
        scopes = ["/team", "/team/child", "/teamwork", "/team-old", "/"]
        storage.save([MemoryRecord(content=scope, scope=scope, embedding=[1, 0]) for scope in scopes])
        assert storage.count("/team") == 4
        assert len(storage.search([1, 0], scope_prefix="/team")) == 4
        storage.reset("/team/")
        assert {record.scope for record in storage.list_records()} == set(scopes[2:])
        storage.reset("/")
        assert storage.count() == 0


def test_scope_normalization():
    with HumemDBStorage(":memory:") as storage:
        paths = ["/team", "/team//x", "//x", "team/y/"]
        storage.save([MemoryRecord(content=path, scope=path, categories=["tea"], embedding=[1, 0]) for path in paths])
        assert storage.count("team") == 3
        assert storage.list_categories("team") == {"tea": 3}
        assert storage.list_scopes() == ["/team", "/x"]
        assert storage.list_scopes("team") == ["/team/x", "/team/y"]
        info = storage.get_scope_info("team//")
        assert info.path == "/team"
        assert info.child_scopes == ["/team/x", "/team/y"]
        assert storage.get_scope_info("/x").child_scopes == []
        assert {record.scope for record in storage.list_records("team")} == {"/team", "/team/x", "/team/y"}
        assert len(storage.search([1, 0], scope_prefix="team//x")) == 1
        assert storage.delete(scope_prefix="team/y") == 1
        storage.reset("team")
        assert storage.list_scopes() == ["/x"]


def test_metadata_json_round_trip_and_key_validation():
    with HumemDBStorage(":memory:") as storage:
        metadata = {"tags": ("drink", {"size": ("small", "large")})}
        record = MemoryRecord(content="tea", metadata=metadata, embedding=[1, 0])
        storage.save([record])
        assert storage.get_record(record.id).metadata == {"tags": ["drink", {"size": ["small", "large"]}]}
        assert len(storage.search([1, 0], metadata_filter=metadata)) == 1
        invalid = {"tags": [{1: "one", "1": "string"}]}
        with pytest.raises(ValueError, match="keys must be strings"):
            storage.save([record.model_copy(update={"metadata": invalid})])
        with pytest.raises(ValueError, match="keys must be strings"):
            storage.search([1, 0], metadata_filter=invalid)
        with pytest.raises(ValueError, match="keys must be strings"):
            storage.delete(metadata_filter=invalid)
        assert storage.delete(metadata_filter=metadata) == 1


def test_embedding_blob_is_little_endian(tmp_path):
    path = tmp_path / "memory.db"
    record = MemoryRecord(content="test", embedding=[1.0, -0.5])
    with HumemDBStorage(path) as storage:
        storage.save([record])
        assert storage.get_record(record.id).embedding == record.embedding
    with humemdb.connect(path) as db:
        blob = db.execute("SELECT embedding FROM crewai_memory").fetchone()[0]
        assert blob == bytes.fromhex("0000803f000000bf")


def test_filters_before_limit_and_combined_delete():
    date = datetime(2026, 1, 2, tzinfo=UTC)
    scope = "/team_%"
    metadata = {"a.b": ["one", 2]}
    match = MemoryRecord(
        content="match",
        scope=scope + "/a",
        embedding=[0, 1],
        categories=["tea"],
        metadata=metadata,
        created_at=(date - timedelta(seconds=1)).astimezone(timezone(timedelta(hours=2))),
    )
    newer = match.model_copy(update={"id": "new", "created_at": date})
    other = match.model_copy(update={"id": "other", "scope": "/teamAB"})
    with HumemDBStorage(":memory:") as storage:
        storage.save(
            [
                MemoryRecord(
                    content=str(i),
                    embedding=[1, 0],
                    categories=["tea"],
                    scope=scope,
                    created_at=date + timedelta(seconds=1),
                )
                for i in range(10)
            ]
            + [match, newer, other]
        )
        filters = dict(scope_prefix=scope, categories=["tea", "coffee"], metadata_filter=metadata)
        assert storage.list_records(scope, offset=10) == [newer, match]
        assert storage.delete(metadata_filter={"missing": None}) == 0
        assert {r.id for r, _ in storage.search([1, 0], **filters)} == {match.id, newer.id}
        assert len(storage.search([1, 0], limit=1, **filters)) == 1
        assert storage.delete(record_ids=[], **filters) == 0
        assert storage.delete(record_ids=[match.id, newer.id], older_than=date, **filters) == 1
        assert storage.get_record(match.id) is None
        assert storage.get_record(newer.id) == newer
        assert storage.get_record(other.id) == other


def test_dimension_and_rollback(tmp_path):
    path = tmp_path / "memory.db"
    record = MemoryRecord(content="tea", embedding=[1, 0])
    with HumemDBStorage(path) as storage:
        storage.save([record])
    with HumemDBStorage(path) as storage:
        with pytest.raises(EmbeddingDimensionMismatchError):
            storage.save([MemoryRecord(content="coffee", embedding=[0, 1]), MemoryRecord(content="bad", embedding=[1])])
        assert storage.list_records() == [record]
        with pytest.raises(EmbeddingDimensionMismatchError):
            storage.search([1])
        with pytest.raises(ValueError):
            storage.save([MemoryRecord(content="bad", embedding=[float("nan"), 1])])
        with pytest.raises(humemdb.OperationalError, match="truncated"):
            with humemdb.limits(max_rows=0):
                storage.delete(metadata_filter={"a": 1})
        assert storage.count() == 1
    with pytest.raises(ValueError, match="embedded"):
        HumemDBStorage("https://example.test")


def test_missing_embedding_and_recall_privacy():
    with HumemDBStorage(":memory:") as storage:
        private = MemoryRecord(content="private tea", private=True, source="ada", embedding=[1, 0])
        plain = MemoryRecord(content="unindexed")
        storage.save([private, plain])
        assert storage.get_record(plain.id).embedding is None
        memory = Memory(storage=storage, embedder=embed)
        try:
            assert memory.recall("tea", depth="shallow") == []
            matches = memory.recall("tea", depth="shallow", source="ada")
            assert [m.record.id for m in matches] == [private.id]
        finally:
            memory.close()


def test_async():
    async def work():
        with HumemDBStorage(":memory:") as storage:
            records = [MemoryRecord(content=str(i), scope="/a", embedding=[1, 0]) for i in range(5)]
            await asyncio.gather(*(storage.asave([record]) for record in records))
            assert len(await storage.asearch([1, 0], scope_prefix="/a")) == 5
            assert await storage.adelete(record_ids=[records[0].id]) == 1
            assert storage.count() == 4

    asyncio.run(work())
