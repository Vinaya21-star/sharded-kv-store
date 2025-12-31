import pytest
from helpers import keys_in

from store import PAGE_SIZE, Entry, Store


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


def test_a_page_keeps_the_newer_entry_of_each_key(store):
    store.apply(entry(5, "five", "a"))
    store.apply(entry(1, "one", "b"))
    store.apply_page([entry(4, "four", "a"), entry(2, None, "b"), entry(1, "new", "c")])
    assert store.get("a") == entry(5, "five", "a")
    assert store.get("b").deleted
    assert store.get("c") == entry(1, "new", "c")


def test_a_page_that_fails_changes_nothing(store):
    with pytest.raises(AttributeError):
        store.apply_page([entry(1), None])
    assert store.get("k") is None
    assert store.apply(entry(1))  # The transaction is over.


def test_entries_survive_reopening(tmp_path):
    first = Store(tmp_path / "test.db")
    first.apply(entry(3, "kept"))
    first.close()
    second = Store(tmp_path / "test.db")
    assert second.get("k") == entry(3, "kept")
    second.close()


def test_pages_cover_one_shard_exactly_once(store):
    wanted = sorted(keys_in(1, PAGE_SIZE * 2 + 1))
    for number, key in enumerate(wanted + keys_in(0, 5)):
        store.apply(entry(1, None if number == 3 else "x", key))
    seen, after = [], ""
    while page := store.page(1, after):
        seen += page
        after = page[-1].key
    assert [e.key for e in seen] == wanted
    assert [e.key for e in seen if e.deleted] == [wanted[3]]
