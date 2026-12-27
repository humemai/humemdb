"""LangGraph checkpoints and pending task writes."""

import asyncio
import json

from langgraph.checkpoint.base import (
    WRITES_IDX_MAP,
    BaseCheckpointSaver,
    CheckpointTuple,
    get_checkpoint_id,
    get_checkpoint_metadata,
)

from humemdb._database import Database

_SCHEMA = """
CREATE TABLE IF NOT EXISTS langgraph_checkpoints (
    id INTEGER PRIMARY KEY,
    thread_id TEXT NOT NULL, checkpoint_ns TEXT NOT NULL, checkpoint_id TEXT NOT NULL,
    parent_id TEXT, encoding TEXT NOT NULL, checkpoint BLOB NOT NULL, metadata TEXT NOT NULL,
    UNIQUE (thread_id, checkpoint_ns, checkpoint_id)
);
CREATE TABLE IF NOT EXISTS langgraph_writes (
    id INTEGER PRIMARY KEY,
    thread_id TEXT NOT NULL, checkpoint_ns TEXT NOT NULL, checkpoint_id TEXT NOT NULL,
    task_id TEXT NOT NULL, task_path TEXT NOT NULL, idx INTEGER NOT NULL,
    channel TEXT NOT NULL, encoding TEXT NOT NULL, value BLOB NOT NULL,
    UNIQUE (thread_id, checkpoint_ns, checkpoint_id, task_id, idx)
);
"""


def _config(thread, ns, checkpoint):
    return {"configurable": {"thread_id": thread, "checkpoint_ns": ns, "checkpoint_id": checkpoint}}


class HumemDBSaver(Database, BaseCheckpointSaver[int]):
    """Save complete snapshots and the writes needed to resume interrupted steps."""

    def __init__(self, database, *, serde=None):
        super().__init__(serde=serde)
        self._open(database, _SCHEMA)

    def put(self, config, checkpoint, metadata, new_versions):
        conf = config["configurable"]
        key = str(conf["thread_id"]), conf.get("checkpoint_ns") or "", checkpoint["id"]
        # A snapshot includes even channels unchanged in new_versions.
        with self._lock:
            self._db.execute(
                """INSERT INTO langgraph_checkpoints
                   (thread_id, checkpoint_ns, checkpoint_id, parent_id, encoding, checkpoint, metadata)
                   VALUES (?, ?, ?, ?, ?, ?, ?)
                   ON CONFLICT(thread_id, checkpoint_ns, checkpoint_id) DO UPDATE SET
                   parent_id=excluded.parent_id, encoding=excluded.encoding,
                   checkpoint=excluded.checkpoint, metadata=excluded.metadata""",
                (
                    *key,
                    get_checkpoint_id(config) or None,
                    *self.serde.dumps_typed(checkpoint),
                    json.dumps(get_checkpoint_metadata(config, metadata)),
                ),
            )
        return _config(*key)

    def put_writes(self, config, writes, task_id, task_path=""):
        conf = config["configurable"]
        key = str(conf["thread_id"]), conf.get("checkpoint_ns") or "", conf["checkpoint_id"]
        # Retries keep ordinary writes. Special channels such as errors replace their own slot.
        with self._lock:
            self._db.executemany(
                """INSERT INTO langgraph_writes
                   (thread_id, checkpoint_ns, checkpoint_id, task_id, task_path, idx, channel, encoding, value)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                   ON CONFLICT(thread_id, checkpoint_ns, checkpoint_id, task_id, idx) DO UPDATE SET
                   task_path=excluded.task_path, channel=excluded.channel,
                   encoding=excluded.encoding, value=excluded.value WHERE excluded.idx < 0""",
                [
                    (*key, task_id, task_path, WRITES_IDX_MAP.get(channel, i), channel, *self.serde.dumps_typed(value))
                    for i, (channel, value) in enumerate(writes)
                ],
            )

    def get_tuple(self, config):
        conf = dict(config["configurable"])
        conf["thread_id"] = str(conf["thread_id"])
        conf["checkpoint_ns"] = conf.get("checkpoint_ns") or ""
        return next(self.list({"configurable": conf}, limit=1), None)

    def list(self, config, *, filter=None, before=None, limit=None):
        if limit is not None and limit < 0:
            raise ValueError("limit must be nonnegative")
        if filter:
            filter = json.loads(json.dumps(filter))
        conditions, params = [], []
        if config is not None:
            conf = config["configurable"]
            for field in ("thread_id", "checkpoint_ns", "checkpoint_id"):
                if field == "checkpoint_id" and not get_checkpoint_id(config):
                    continue
                if conf.get(field) is not None:
                    conditions.append(f"{field} = ?")
                    params.append(str(conf[field]))
        if before is not None and get_checkpoint_id(before):
            conditions.append("checkpoint_id < ?")
            params.append(get_checkpoint_id(before))
        sql = """SELECT thread_id, checkpoint_ns, checkpoint_id, parent_id, encoding, checkpoint, metadata
                 FROM langgraph_checkpoints"""
        if conditions:
            sql += " WHERE " + " AND ".join(conditions)
        sql += " ORDER BY checkpoint_id DESC"
        if limit is not None and not filter:
            sql += " LIMIT ?"
            params.append(limit)

        # Read writes and checkpoints from one snapshot. Never hold the lock across a yield.
        results = []
        with self._lock, self._snapshot():
            for thread, ns, cid, parent, encoding, blob, raw in self._execute(sql, params):
                if limit is not None and len(results) >= limit:
                    break
                metadata = json.loads(raw)
                if filter and any(metadata.get(k) != v for k, v in filter.items()):
                    continue
                writes = self._execute(
                    """SELECT task_id, channel, encoding, value FROM langgraph_writes
                       WHERE thread_id=? AND checkpoint_ns=? AND checkpoint_id=? ORDER BY task_path, task_id, idx""",
                    (thread, ns, cid),
                )
                results.append(
                    CheckpointTuple(
                        _config(thread, ns, cid),
                        self.serde.loads_typed((encoding, blob)),
                        metadata,
                        _config(thread, ns, parent) if parent is not None else None,
                        [
                            (task, channel, self.serde.loads_typed((kind, value)))
                            for task, channel, kind, value in writes
                        ],
                    )
                )
        return iter(results)

    def delete_thread(self, thread_id):
        with self._lock, self._db.transaction():
            self._db.execute("DELETE FROM langgraph_writes WHERE thread_id=?", (str(thread_id),))
            self._db.execute("DELETE FROM langgraph_checkpoints WHERE thread_id=?", (str(thread_id),))

    async def aget_tuple(self, config):
        return await asyncio.to_thread(self.get_tuple, config)

    async def alist(self, config, *, filter=None, before=None, limit=None):
        for item in await asyncio.to_thread(self.list, config, filter=filter, before=before, limit=limit):
            yield item

    async def aput(self, config, checkpoint, metadata, new_versions):
        return await asyncio.to_thread(self.put, config, checkpoint, metadata, new_versions)

    async def aput_writes(self, config, writes, task_id, task_path=""):
        await asyncio.to_thread(self.put_writes, config, writes, task_id, task_path)

    async def adelete_thread(self, thread_id):
        await asyncio.to_thread(self.delete_thread, thread_id)
