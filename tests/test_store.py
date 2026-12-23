from __future__ import annotations

import os
import subprocess
import sys
import threading
from pathlib import Path

import pytest

from flashduck import (
    FlashDuckError,
    LockedError,
    SchemaError,
    Store,
    UniqueError,
    VersionConflictError,
)

ROOT = str(Path(__file__).resolve().parent.parent)
ANN = {"id": 1, "email": "ann@example.com", "name": "Ann", "profile": {"team": "ops"}}


def test_insert_update_delete(store):
    assert store.insert("users", ANN) == 1
    assert store.get("users", 1) == {**ANN, "_version": 1}
    assert store.update("users", 1, {"name": "Anne"}) == 2
    assert store.get("users", 1)["profile"] == {"team": "ops"}
    store.delete("users", 1)
    assert store.get("users", 1) is None


@pytest.mark.parametrize("rows", [
    [{"id": 1, "email": "other@example.com"}],
    [{"id": 2, "email": "ann@example.com"}],
    [{"id": 2, "email": "b@example.com"}, {"id": 2, "email": "c@example.com"}],
    [{"id": "2", "email": "b@example.com"}, {"id": 2, "email": "c@example.com"}],
    [{"id": 2, "email": "b@example.com"}, {"id": 3, "email": "b@example.com"}],
])
def test_duplicates_are_refused_and_nothing_is_saved(store, rows):
    store.insert("users", ANN)
    with pytest.raises(UniqueError):
        store.insert("users", rows)
    assert store.query("SELECT count(*) AS n FROM users") == [{"n": 1}]


def test_update_cannot_take_another_rows_unique_value(store):
    store.insert("users", [ANN, {"id": 2, "email": "bo@example.com"}])
    with pytest.raises(UniqueError):
        store.update("users", 2, {"email": "ann@example.com"})
    store.update("users", 1, {"email": "ann@example.com"})


def test_rows_without_a_unique_value_do_not_clash(store):
    store.insert("users", [{"id": 1}, {"id": 2}])


def test_version_check(store):
    store.insert("users", ANN)
    store.update("users", 1, {"name": "Anne"}, expected_version=1)
    with pytest.raises(VersionConflictError):
        store.update("users", 1, {"name": "Annie"}, expected_version=1)
    with pytest.raises(VersionConflictError):
        store.delete("users", 1, expected_version=1)
    with pytest.raises(VersionConflictError):
        store.update("users", 99, {"name": "x"})
    assert store.get("users", 1)["name"] == "Anne"


def test_concurrent_updates_are_all_applied_in_turn(store):
    store.insert("users", {"id": 1, "name": "0"})
    errors = []

    def add_one():
        try:
            for _ in range(10):
                with store.transaction() as tx:
                    row = tx.get("users", 1)
                    tx.update("users", 1, {"name": str(int(row["name"]) + 1)})
        except Exception as exc:
            errors.append(exc)

    threads = [threading.Thread(target=add_one) for _ in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert not errors
    assert store.get("users", 1)["name"] == "40"


def test_transaction_is_all_or_nothing(store):
    with pytest.raises(RuntimeError):
        with store.transaction() as tx:
            tx.insert("users", ANN)
            raise RuntimeError("stop")
    assert store.get("users", 1) is None
    store.insert("users", ANN)


def test_nested_use_is_refused_instead_of_hanging(store):
    with store.transaction():
        with pytest.raises(FlashDuckError):
            store.insert("users", ANN)
        with pytest.raises(FlashDuckError):
            store.query("SELECT 1")


@pytest.mark.parametrize("sql", [
    "DELETE FROM users",
    "DROP TABLE users",
    "SELECT 1; DELETE FROM users",
    "SELECT * FROM ducklake_flush_inlined_data('lake')",
    "SELECT * FROM read_text('/etc/hostname')",
    "COPY users TO 'out.csv'",
    "SET enable_external_access = true",
])
def test_query_cannot_change_data_or_read_other_files(store, sql):
    store.insert("users", ANN)
    with pytest.raises(Exception):
        store.query(sql)
    assert store.query("SELECT count(*) AS n FROM users") == [{"n": 1}]


@pytest.mark.parametrize("arguments", [
    ("bad name", {"id": "INTEGER"}, "id"),
    ("t", {"id": "INTEGER); DROP TABLE users; --"}, "id"),
    ("t", {"id": "INTEGER"}, "missing"),
    ("users", {"id": "INTEGER"}, "id"),
    ("_flashduck_x", {"id": "INTEGER"}, "id"),
])
def test_bad_schema_is_refused(store, arguments):
    with pytest.raises(SchemaError):
        store.create_table(*arguments)
    assert store.tables() == ["users"]


def test_keys_are_required_and_fixed(store):
    with pytest.raises(SchemaError):
        store.insert("users", {"name": "no id"})
    with pytest.raises(SchemaError):
        store.insert("users", {"id": 1, "colour": "red"})
    store.insert("users", ANN)
    with pytest.raises(SchemaError):
        store.update("users", 1, {"id": 2})


def test_composite_key(store):
    store.create_table("members", {"team": "VARCHAR", "user_id": "INTEGER"}, ["team", "user_id"])
    store.insert("members", [{"team": "a", "user_id": 1}, {"team": "a", "user_id": 2}])
    with pytest.raises(UniqueError):
        store.insert("members", {"team": "a", "user_id": 1})
    store.delete("members", ("a", 1))
    assert store.get("members", ("a", 2)) is not None


def test_history_survives_column_changes_and_compaction(store):
    store.insert("users", ANN)
    store.update("users", 1, {"name": "Anne"})
    store.migrate([("add-phone", lambda tx: tx.add_column("users", "phone", "VARCHAR"))])
    store.update("users", 1, {"phone": "123"})
    store.delete("users", 1)

    def changes():
        return [(c["change"], c["row"]["name"]) for c in store.history("users", 1)]

    expected = [("insert", "Ann"), ("update", "Anne"), ("update", "Anne"), ("delete", "Anne")]
    assert changes() == expected
    store.compact(keep_days=30)
    assert changes() == expected


def test_compact_keeps_current_rows(store):
    store.insert("users", [{"id": i, "name": str(i)} for i in range(100)])
    store.delete("users", 5)
    store.compact(keep_days=0)
    assert store.query("SELECT count(*) AS n, max(id) AS m FROM users") == [{"n": 99, "m": 99}]


def test_migrations_run_once(store):
    steps = [("one", lambda tx: tx.create_table("roles", {"name": "VARCHAR"}, "name"))]
    assert store.migrate(steps) == ["one"]
    assert store.migrate(steps) == []


def test_data_survives_reopening(tmp_path):
    with Store.open(tmp_path) as store:
        store.create_table("t", {"id": "INTEGER", "at": "TIMESTAMPTZ"}, "id")
        store.insert("t", [{"id": i} for i in range(1200)])
    with Store.open(tmp_path) as store:
        assert store.query("SELECT count(*) AS n FROM t") == [{"n": 1200}]


def test_one_writer_per_folder_but_readers_allowed(tmp_path):
    with Store.open(tmp_path) as store:
        store.create_table("t", {"id": "INTEGER"}, "id")
        with pytest.raises(LockedError):
            Store.open(tmp_path)
        with Store.open(tmp_path, read_only=True) as reader:
            store.insert("t", {"id": 1})
            assert reader.query("SELECT * FROM t") == [{"id": 1, "_version": 1}]
            with pytest.raises(FlashDuckError):
                reader.insert("t", {"id": 2})


def test_a_folder_with_other_data_files_is_left_alone(tmp_path):
    (tmp_path / "data").mkdir()
    (tmp_path / "data" / "mine.parquet").write_bytes(b"keep")
    with pytest.raises(FlashDuckError, match="other files"):
        Store.open(tmp_path)
    assert (tmp_path / "data" / "mine.parquet").read_bytes() == b"keep"


def test_reading_in_another_process_does_not_fail_saves(tmp_path):
    reader = (
        "import sys, time\n"
        "from flashduck import Store\n"
        "with Store.open(sys.argv[1], read_only=True) as store:\n"
        "    print('ready', flush=True)\n"
        "    end = time.time() + 4\n"
        "    while time.time() < end:\n"
        "        store.query('SELECT count(*) FROM t')\n"
    )
    with Store.open(tmp_path) as store:
        store.create_table("t", {"id": "INTEGER"}, "id")
        child = subprocess.Popen(
            [sys.executable, "-c", reader, str(tmp_path)], stdout=subprocess.PIPE, text=True,
            env={**os.environ, "PYTHONPATH": ROOT},
        )
        assert child.stdout.readline().strip() == "ready"
        saved = 0
        while child.poll() is None:
            store.insert("t", {"id": saved})
            saved += 1
        assert child.returncode == 0 and saved > 0
