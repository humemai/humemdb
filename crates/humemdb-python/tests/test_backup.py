import humemdb


def test_a_backup_larger_than_the_page_cache_opens_and_reads(tmp_path):
    """`VACUUM INTO`, then open the copy and read it (#836)."""
    rows = 2000
    source = humemdb.connect(tmp_path / "source.db")
    source.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, x TEXT)")
    with source.transaction():
        source.executemany("INSERT INTO t(x) VALUES (?)", [("v" * 1000,)] * rows)
    # 10 pages, so that the copy of about 700 pages does not stay in memory until the end
    source.execute("PRAGMA cache_size = 10")
    backup = tmp_path / "backup.db"
    source.execute("VACUUM INTO ?", (str(backup),))
    source.close()

    copy = humemdb.connect(backup)
    assert copy.checksums
    assert copy.execute("SELECT count(*), min(x), max(x) FROM t").fetchall() == [(rows, "v" * 1000, "v" * 1000)]
    assert copy.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
    copy.close()
