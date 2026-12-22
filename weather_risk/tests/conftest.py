import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parents[1]))


@pytest.fixture(scope="session")
def spark():
    from pipeline import get_spark
    session = get_spark()
    yield session
    session.stop()
