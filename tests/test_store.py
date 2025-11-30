import pytest

from store import Entry, Store


@pytest.fixture
def store(tmp_path):
    store = Store(tmp_path / "test.db")
    yield store
    store.close()


def entry(version, value="x", key="k"):
    return Entry(key=key, version=version, value=value, deleted=value is None)


def test_newer_entry_replaces_older(store):
    assert store.apply(entry(1, "one"))
    assert store.apply(entry(5, "five"))
    assert store.get("k") == entry(5, "five")


def test_repeated_and_late_entries_are_ignored(store):
    store.apply(entry(5, "five"))
    assert not store.apply(entry(5, "five"))
    assert not store.apply(entry(4, "four"))
    assert store.get("k") == entry(5, "five")


def test_a_late_value_does_not_undo_a_delete(store):
    store.apply(entry(1, "one"))
    store.apply(entry(2, None))
    assert not store.apply(entry(1, "one"))
    assert store.get("k").deleted


def test_entries_survive_reopening(tmp_path):
    first = Store(tmp_path / "test.db")
    first.apply(entry(3, "kept"))
    first.close()
    second = Store(tmp_path / "test.db")
    assert second.get("k") == entry(3, "kept")
    second.close()
