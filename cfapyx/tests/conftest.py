import pytest

from cfapyx.tests.data import (
    fetch_rain_fragments,
    fetch_testrain_dataset,
    resolve_cache_dir,
)


def pytest_collection_modifyitems(items):
    CLASS_ORDER = ["TestPath", "TestCFAWrite", "TestCFARead"]

    sorted_items = items.copy()
    class_mapping = {
        item: item.cls.__name__ if item.cls is not None else "" for item in items
    }

    # Iteratively move tests of each class to the end of the test queue
    for class_ in CLASS_ORDER:
        sorted_items = [it for it in sorted_items if class_mapping[it] != class_] + [
            it for it in sorted_items if class_mapping[it] == class_
        ]

    items[:] = sorted_items


@pytest.fixture(scope="session")
def pooch_cache_dir():
    """Return the resolved Pooch cache directory for remote test data."""
    return str(resolve_cache_dir())


@pytest.fixture(scope="session")
def rain_fragments(pooch_cache_dir):
    """Fetch ``rain/example*.nc`` fragments from GitHub via Pooch."""
    return fetch_rain_fragments(cache_dir=pooch_cache_dir)


@pytest.fixture(scope="session")
def testrain_dataset(pooch_cache_dir):
    """Fetch ``testrain.nca`` and its fragment files from GitHub via Pooch."""
    return fetch_testrain_dataset(cache_dir=pooch_cache_dir)
