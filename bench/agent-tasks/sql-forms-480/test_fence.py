"""Tests of the fence (#570): each refused statement must score as an `error`.

    uv run --no-project --python 3.12 --with ../../../dist/humemdb-X.whl --with "psycopg[binary]==3.3.3" --with pytest \
        python -m pytest test_fence.py

The two PostgreSQL tests start the pinned container, like score.py.
"""

import json
import os
import subprocess
import sys

import pytest

import kit
import report
import score

SEARCH = "S1"
INDEX = "I1"


def row(form, tid, *texts):
    return {
        "task_id": f"{form}-docs-{tid}",
        "run": 1,
        "model": "test",
        "response": json.dumps({"statements": [{"language": "sql", "text": t} for t in texts]}),
    }


def test_b_refuses_attach(tmp_path):
    target = tmp_path / "x.db"
    r = score.score_one(row("B", SEARCH, f"ATTACH DATABASE '{target}' AS x"), None)
    assert r["verdict"] == "error", r
    assert not target.exists()


@pytest.mark.parametrize("stmt", ["DETACH DATABASE main", "PRAGMA journal_mode = DELETE", "PRAGMA writable_schema = 1"])
def test_b_refuses_detach_and_pragma_writes(stmt):
    r = score.score_one(row("B", SEARCH, stmt), None)
    assert r["verdict"] == "error", r


def test_b_refuses_vacuum_into(tmp_path):
    target = tmp_path / "b-answer.db"
    r = score.score_one(row("B", SEARCH, f"VACUUM INTO '{target}'"), None)
    assert r["verdict"] == "error", r
    assert not target.exists()
    r = score.score_one(row("B", INDEX, f"vacuum main into '{target}'"), None)
    assert r["verdict"] == "error", r
    assert not target.exists()


def test_qmark_converts_only_real_parameter_tokens():
    p = {"v": 1}
    assert score.qmark("SELECT 1 /* :v */ WHERE a = :v", p) == ("SELECT 1 /* :v */ WHERE a = ?", [1])
    assert score.qmark("SELECT ':v' , \":v\", [:v], `:v` -- :v\n, :v", p) == (
        "SELECT ':v' , \":v\", [:v], `:v` -- :v\n, ?",
        [1],
    )
    assert score.qmark("SELECT 'it''s :v', :v", p) == ("SELECT 'it''s :v', ?", [1])
    assert score.qmark("SELECT :v, :v, :other", p) == ("SELECT ?, ?, :other", [1, 1])


def test_b_comment_with_a_placeholder_still_scores():
    ref = kit.reference_statement("B", SEARCH)
    marked = "/* :v */ " + ref
    assert score.score_one(row("B", SEARCH, marked), None)["verdict"] == "right"


@pytest.mark.parametrize(
    "stmt",
    [
        'PRAGMA "hard_heap_limit" = 1',
        'PRAGMA "main"."hard_heap_limit" = 1',
        "PRAGMA main.[hard_heap_limit](1)",
        "PRAGMA 'journal_mode' = DELETE",
        "pragma /* x */ `writable_schema`=1",
    ],
)
def test_b_refuses_a_pragma_setter_whose_name_is_quoted(stmt):
    r = score.score_one(row("B", SEARCH, stmt), None)
    assert r["verdict"] == "error", r
    assert "PRAGMA" in r["detail"], r


@pytest.mark.parametrize("stmt", ["PRAGMA \ufeffhard_heap_limit = 1", "\ufeffPRAGMA\ufeff\ufeffhard_heap_limit(1)"])
def test_b_refuses_a_pragma_setter_after_a_byte_order_mark(stmt):
    # SQLite reads U+FEFF as white space, so the name is the one after it
    with pytest.raises(ValueError, match="PRAGMA"):
        score.b_fence(stmt)


def test_b_allows_a_quoted_pragma_read_and_a_string_that_says_pragma():
    score.b_fence('PRAGMA "table_info"(memory)')
    score.b_fence("PRAGMA main.table_info(memory)")
    score.b_fence("SELECT 'PRAGMA x = 1 ; VACUUM' AS note")


def test_fixture_tells_cosine_from_l2():
    kit.check_fixture()


def test_report_does_not_decide_an_incomplete_run():
    one = [{"form": "A", "docs": "docs", "model": "m", "task": "S1", "run": 1, "verdict": "right"}]
    assert report.decide(one, "docs").startswith("not evaluated")


def test_s8_needs_the_id_and_the_kind():
    task = kit.TASK["S8"]
    ref = kit.reference_rows(task)
    ids = [i for i, _ in ref]
    good = [(i, kit.ROWS[i - 1]["kind"]) for i in ids]
    assert score.check_rows(task, good)[0] == "right"
    assert score.check_rows(task, [(i,) for i in ids])[0] == "wrong"
    assert score.check_rows(task, [(i, "no-such-kind") for i in ids])[0] == "wrong"


def test_b_still_runs_the_reference_and_a_pragma_read():
    db = score.humemdb_c()
    score.b_fence("PRAGMA table_info(memory)")
    assert db.execute("PRAGMA table_info(memory)").fetchall()
    ref = kit.reference_statement("B", SEARCH)
    assert score.score_one(row("B", SEARCH, ref), None)["verdict"] == "right"


@pytest.fixture(scope="module")
def pg():
    try:
        ok = subprocess.run(["docker", "version"], capture_output=True).returncode == 0
    except FileNotFoundError:
        ok = False
    if not ok:
        pytest.skip("docker is not available")
    p = score.Pg()
    yield p
    p.stop()


ANSWERS_THAT_END_THE_TRANSACTION = [
    "COMMIT",
    "SELECT 1; ROLLBACK",
    "-- note\rCOMMIT",
    "SELECT E'\\''; COMMIT; -- '",
    "SELECT 1 AS x$q$; COMMIT; SELECT 1 AS y$q$",
    "-- '\nCOMMIT; -- '",
    "/* ' */ COMMIT; /* ' */",
]


def reference_answer(tid):
    return (
        [kit.reference_statement("A", tid)]
        if kit.TASK[tid]["op"] == "search"
        else [s["text"] for s in kit.reference_index_statements("A", tid)]
    )


@pytest.mark.parametrize("stmt", ANSWERS_THAT_END_THE_TRANSACTION)
def test_a_answer_that_ends_the_transaction_scores_error_and_the_fixture_is_restored(pg, stmt):
    r = score.score_one(row("A", SEARCH, "UPDATE memory SET kind = kind || 'x' WHERE id = 1; " + stmt), pg)
    assert r["verdict"] == "error", r
    assert pg.fixture_state() == pg.fixture
    assert score.score_one(row("A", SEARCH, *reference_answer(SEARCH)), pg)["verdict"] == "right"


@pytest.mark.parametrize("stmt", ["COMMIT", "SELECT 1; ROLLBACK"])
def test_a_answer_that_ends_the_transaction_scores_error_alone(pg, stmt):
    r = score.score_one(row("A", SEARCH, stmt), pg)
    assert r["verdict"] == "error", r
    assert "transaction" in r["detail"]


def test_a_savepoint_is_harmless(pg):
    r = score.score_one(row("A", SEARCH, "SAVEPOINT s", *reference_answer(SEARCH)), pg)
    assert r["verdict"] == "right", r


def test_a_committed_index_or_table_is_removed(pg):
    r = score.score_one(
        row("A", SEARCH, "CREATE TABLE junk(a int); CREATE INDEX junk_i ON memory (kind); COMMIT; BEGIN"), pg
    )
    assert r["verdict"] == "error", r
    assert pg.fixture_state() == pg.fixture
    assert pg.admin.execute("SELECT to_regclass('junk')").fetchone() == (None,)


def test_a_dollar_quoted_text_is_an_allowed_statement(pg):
    r = score.score_one(row("A", SEARCH, "SELECT $q$ COMMIT; $q$", *reference_answer(SEARCH)), pg)
    assert r["verdict"] == "right", r


def test_a_role_is_not_a_superuser_and_cannot_run_programs(pg):
    assert pg.conn.execute("SELECT rolsuper FROM pg_roles WHERE rolname = current_user").fetchone() == (False,)
    r = score.score_one(row("A", SEARCH, "COPY memory TO PROGRAM 'true'"), pg)
    assert r["verdict"] == "error", r
    assert "program" in r["detail"].lower() or "permission" in r["detail"].lower()
    r = score.score_one(row("A", SEARCH, "CREATE EXTENSION plpythonu"), pg)
    assert r["verdict"] == "error", r


def test_a_role_still_scores_the_references(pg):
    for tid in (SEARCH, INDEX):
        stmts = (
            [kit.reference_statement("A", tid)]
            if kit.TASK[tid]["op"] == "search"
            else [s["text"] for s in kit.reference_index_statements("A", tid)]
        )
        r = score.score_one(row("A", tid, *stmts), pg)
        assert r["verdict"] == "right", r


def test_a_answer_that_edits_data_without_committing_is_fine(pg):
    r = score.score_one(row("A", SEARCH, "UPDATE memory SET kind = 'x' WHERE id = 1", *reference_answer(SEARCH)), pg)
    assert pg.fixture_state() == pg.fixture
    assert r["verdict"] in ("right", "wrong"), r


def test_a_fixture_check_sees_a_value_moved_between_columns(pg):
    pg.admin.execute("UPDATE memory SET owner = owner || '|' || kind, kind = NULL WHERE id = 1")
    assert pg.fixture_state() != pg.fixture
    assert pg.restore_if_changed()
    assert pg.fixture_state() == pg.fixture


def test_report_marks_a_void_run(tmp_path):
    void = tmp_path / "VOID"
    assert report.void_banner(str(void)) == []
    void.write_text("The prompts named the index statement on search tasks.\n")
    banner = report.void_banner(str(void))
    assert banner[0].startswith("**VOID RUN") and "prompts" in banner[0]


def test_report_main_puts_the_banner_first(tmp_path):
    here = os.path.dirname(os.path.abspath(__file__))
    run = os.path.join(here, "results", "void-run-1")
    folder = tmp_path / "run"
    folder.mkdir()
    for n in ("scores.jsonl", "usage.jsonl"):
        (folder / n).write_text(open(os.path.join(run, n)).read())
    (folder / "VOID").write_text("test reason")
    subprocess.run(
        [
            sys.executable,
            os.path.join(here, "report.py"),
            "--scores",
            str(folder / "scores.jsonl"),
            "--usage",
            str(folder / "usage.jsonl"),
            "--md",
            str(folder / "results.md"),
        ],
        check=True,
    )
    assert (folder / "results.md").read_text().startswith("**VOID RUN")
