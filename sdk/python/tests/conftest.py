import pytest

import driply


@pytest.fixture
def db(tmp_path):
    """A fresh database in a temporary folder, closed after the test."""
    database = driply.open(tmp_path / "test.drip")
    yield database
    database.close()
