import pytest

import humemdb


@pytest.fixture
def path(tmp_path):
    """A file in a new directory; the database closes when its last connection does."""
    return tmp_path / "test.db"


@pytest.fixture
def mem():
    conn = humemdb.connect(":memory:")
    yield conn
    conn.close()
