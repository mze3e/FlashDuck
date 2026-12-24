"""``cache=True`` must answer as the store does without it."""

from __future__ import annotations

import threading
from datetime import datetime, timezone

import pytest

from flashduck import FlashDuckError, Store, UniqueError, VersionConflictError

pytest.importorskip("pyarrow")

COLUMNS = {"id": "INTEGER", "name": "VARCHAR", "info": "JSON", "at": "TIMESTAMPTZ", "size": "BIGINT"}
AT = datetime(2026, 3, 1, 12, tzinfo=timezone.utc)


def fill(store):
    store.create_table("things", COLUMNS, "id", ["name"])
    store.insert("things", [{"id": 1, "name": "a", "info": {"n": 1}, "at": AT, "size": 5},
                            {"id": 2, "name": "b", "info": None, "at": None, "size": None}])


def answers(store):
    return (
        store.query("SELECT * FROM things ORDER BY id"), store.get("things", 1), store.get("things", 9),
        store.tables(), store.schema("things"),
    )


def test_reads_match_the_store_before_and_after_reopening(tmp_path):
    with Store.open(tmp_path / "s", cache=True) as store:
        fill(store)
        store.update("things", 1, {"name": "c", "info": {"n": [2]}})
        store.delete("things", 2)
        with store.transaction() as tx:
            tx.add_column("things", "extra", "VARCHAR")
            tx.insert("things", {"id": 3, "name": "d", "extra": "x"})
            assert tx.get("things", 3)["extra"] == "x"
        cached = answers(store)
    for cache in (False, True):
        with Store.open(tmp_path / "s", cache=cache) as store:
            assert answers(store) == cached
    assert cached[1]["info"] == {"n": [2]} and cached[1]["at"] == AT and cached[1]["_version"] == 2


def test_nothing_is_kept_from_a_failed_transaction(tmp_path):
    with Store.open(tmp_path / "s", cache=True) as store:
        fill(store)
        before = answers(store)
        with pytest.raises(RuntimeError):
            with store.transaction() as tx:
                tx.update("things", 1, {"size": 99})
                raise RuntimeError
        with pytest.raises(UniqueError):
            store.insert("things", {"id": 3, "name": "a"})
        with pytest.raises(VersionConflictError):
            store.update("things", 1, {"size": 1}, expected_version=7)
        assert answers(store) == before
        store.insert("things", {"id": 3, "name": "z"})
        assert len(store.query("SELECT * FROM things")) == 3


def test_others_read_the_last_save_while_one_writes(tmp_path):
    with Store.open(tmp_path / "s", cache=True) as store:
        fill(store)
        seen = []
        with store.transaction() as tx:
            tx.update("things", 1, {"size": 99})
            with pytest.raises(FlashDuckError):
                store.get("things", 1)
            other = threading.Thread(target=lambda: seen.append(store.get("things", 1)["size"]))
            other.start()
            other.join(timeout=30)
        assert seen == [5] and store.get("things", 1)["size"] == 99


def test_history_still_comes_from_the_store(tmp_path):
    with Store.open(tmp_path / "s", cache=True) as store:
        fill(store)
        store.update("things", 1, {"size": 6})
        assert [e["change"] for e in store.history("things", 1)] == ["insert", "update"]


@pytest.mark.parametrize("sql", [
    "DELETE FROM things", "SELECT * FROM read_csv('/etc/hostname')", "SELECT 1; DROP TABLE things",
])
def test_a_cached_query_can_do_no_more(tmp_path, sql):
    with Store.open(tmp_path / "s", cache=True) as store:
        fill(store)
        with pytest.raises(Exception):
            store.query(sql)
        assert len(store.query("SELECT * FROM things")) == 2


def test_a_migration_runs_once_with_a_cache(tmp_path):
    steps = [("one", lambda tx: tx.create_table("roles", {"name": "VARCHAR"}, "name"))]
    with Store.open(tmp_path / "s", cache=True) as store:
        assert store.migrate(steps) == ["one"]
        assert store.migrate(steps) == []
    with Store.open(tmp_path / "s", cache=True) as store:
        assert store.migrate(steps) == []


def test_any_table_name_can_be_cached(tmp_path):
    with Store.open(tmp_path / "s", cache=True) as store:
        store.create_table("loading", {"id": "INTEGER"}, "id")
        store.insert("loading", {"id": 1})
    with Store.open(tmp_path / "s", cache=True) as store:
        assert store.query("SELECT id FROM loading") == [{"id": 1}]


def test_a_migration_time_is_the_same_after_reopening(tmp_path):
    ask = "SELECT applied_at FROM _flashduck_migrations"
    with Store.open(tmp_path / "s", cache=True) as store:
        store.migrate([("one", lambda tx: None)])
        with store.transaction() as tx:
            before = tx.query(ask)
    with Store.open(tmp_path / "s", cache=True) as store:
        with store.transaction() as tx:
            assert tx.query(ask) == before
