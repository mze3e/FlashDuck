"""Regression tests for data-loss and access defects."""

import threading

import pandas as pd
import pytest

from flashduck import Config, FlashDuckEngine, S3SyncManager

from test_s3_sync import fake_s3  # noqa: F401


def make_engine(root, **kwargs):
    return FlashDuckEngine(Config(table_name="users", db_root=str(root), **kwargs))


def rows(engine):
    result = engine.sql("SELECT id, name, age FROM users ORDER BY id")
    assert result["success"], result
    return [(r["id"], r["name"], r["age"]) for r in result["data"]]


@pytest.fixture
def seeded(tmp_path):
    pd.DataFrame(
        {"id": [1, 2], "name": ["Ann", "Bo"], "age": [30, 40]}
    ).to_parquet(tmp_path / "users.parquet", index=False)
    return tmp_path


def test_update_keeps_other_fields_and_survives_restart(seeded):
    engine = make_engine(seeded)
    engine.enqueue_upsert(1, {"name": "Anne"})
    assert rows(engine) == [(1, "Anne", 30), (2, "Bo", 40)]

    restarted = make_engine(seeded)
    restarted.force_refresh()
    assert rows(restarted) == [(1, "Anne", 30), (2, "Bo", 40)]


def test_delete_survives_restart_and_record_can_be_added_again(seeded):
    engine = make_engine(seeded)
    engine.enqueue_delete("2")  # the CLI passes ids as text
    assert rows(engine) == [(1, "Ann", 30)]

    restarted = make_engine(seeded)
    restarted.force_refresh()
    assert rows(restarted) == [(1, "Ann", 30)]

    restarted.enqueue_upsert(2, {"name": "Bea", "age": 41})
    assert rows(restarted) == [(1, "Ann", 30), (2, "Bea", 41)]


def test_several_tables_load(seeded):
    pd.DataFrame({"id": [1]}).to_parquet(seeded / "orders.parquet", index=False)
    pd.DataFrame({"id": [1]}).to_parquet(seeded / "products.parquet", index=False)
    engine = make_engine(seeded)
    engine.force_refresh()
    assert sorted(engine.cache_manager.get_table_names()) == ["orders", "products", "users"]


def test_delete_every_row(seeded):
    engine = make_engine(seeded)
    engine.enqueue_delete(1)
    engine.enqueue_delete(2)
    assert rows(engine) == []


def test_insert_into_new_table(tmp_path):
    engine = make_engine(tmp_path)
    engine.enqueue_upsert(7, {"name": "Cy", "age": 5})
    assert rows(engine) == [(7, "Cy", 5)]


def test_direct_parquet_query_respects_deletes(seeded):
    engine = make_engine(seeded)
    engine.enqueue_delete(1)
    result = engine.query_engine.execute_sql_direct_parquet("SELECT id FROM users", str(seeded))
    assert [r["id"] for r in result["data"]] == [2]


def test_failed_upload_keeps_pending_write(seeded):
    engine = make_engine(seeded)
    path = engine.enqueue_upsert(1, {"name": "Anne"})

    def fail(_):
        raise IOError("offline")

    assert engine.process_pending_writes(fail) == []
    assert engine.list_pending_writes() == [path]
    assert engine.process_pending_writes(lambda _: None) == [path]
    assert engine.list_pending_writes() == []


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT * FROM read_text('/etc/hostname')",
        "SELECT * FROM '/etc/passwd'",
        "SELECT * FROM read_csv('https://example.com/a.csv')",
    ],
)
def test_queries_cannot_reach_files_or_network(seeded, sql):
    engine = make_engine(seeded)
    engine.force_refresh()
    result = engine.sql(sql)
    assert not result["success"]
    assert not result["data"]


def s3_manager(root):
    return S3SyncManager(Config(db_root=str(root), s3_bucket="bucket"))


def test_first_s3_sync_uploads_instead_of_deleting(seeded, fake_s3):  # noqa: F811
    s3_manager(seeded).sync_once()
    assert (seeded / "users.parquet").exists()
    assert "users.parquet" in fake_s3.objects


def test_s3_sync_uploads_new_files_and_survives_wiped_bucket(seeded, fake_s3):  # noqa: F811
    manager = s3_manager(seeded)
    manager.sync_once()

    (seeded / "new.txt").write_text("new")
    manager.sync_once()
    assert fake_s3.objects["new.txt"] == b"new"

    fake_s3.objects.clear()
    manager.sync_once()
    assert (seeded / "users.parquet").exists()
    assert set(fake_s3.objects) == {"users.parquet", "new.txt"}


def test_s3_sync_refuses_keys_outside_db_root(tmp_path, fake_s3):  # noqa: F811
    fake_s3.objects["../escape.txt"] = b"x"
    with pytest.raises(ValueError):
        s3_manager(tmp_path / "db").sync_once()
    assert not (tmp_path / "escape.txt").exists()


def test_reads_while_reloading(seeded):
    engine = make_engine(seeded)
    engine.force_refresh()
    errors = []
    done = threading.Event()

    def reload():
        for _ in range(50):
            engine.force_refresh()
        done.set()

    def read():
        while not done.is_set():
            result = engine.sql("SELECT COUNT(*) AS n FROM users")
            info = engine.get_table_info()
            if not result["success"] or "error" in info:
                errors.append((result, info))

    threads = [threading.Thread(target=f) for f in (reload, read, read)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert errors == []


def test_refresh_and_export_do_not_deadlock(seeded):
    engine = make_engine(seeded)
    engine.force_refresh()

    def repeat(action):
        for _ in range(100):
            action()

    threads = [
        threading.Thread(target=repeat, args=(f,), daemon=True)
        for f in (engine.force_refresh, engine.write_parquet)
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30)
    assert not any(t.is_alive() for t in threads)


def test_wiped_bucket_with_a_pending_write_deletes_nothing(seeded, fake_s3):  # noqa: F811
    manager = s3_manager(seeded)
    manager.sync_once()
    fake_s3.objects.clear()

    make_engine(seeded).enqueue_upsert(1, {"name": "Anne"})
    manager.sync_once()
    assert (seeded / "users.parquet").exists()


def test_queued_writes_never_become_tables(seeded, tmp_path_factory, fake_s3):  # noqa: F811
    make_engine(seeded).enqueue_upsert(1, {"name": "Anne"})
    s3_manager(seeded).sync_once()

    restored = tmp_path_factory.mktemp("restored")
    s3_manager(restored).sync_once()
    for root in (seeded, restored):
        engine = make_engine(root)
        engine.force_refresh()
        assert engine.cache_manager.get_table_names() == ["users"]
        assert rows(engine) == [(1, "Anne", 30), (2, "Bo", 40)]


def test_payload_cannot_change_the_primary_key(tmp_path):
    pd.DataFrame({"key": ["a", "b"], "name": ["A", "B"]}).to_parquet(
        tmp_path / "users.parquet", index=False
    )
    engine = make_engine(tmp_path)
    with pytest.raises(ValueError, match="primary key"):
        engine.enqueue_upsert("a", {"id": 99})
    result = engine.sql("SELECT key, name FROM users ORDER BY key")
    assert [(r["key"], r["name"]) for r in result["data"]] == [("a", "A"), ("b", "B")]


def test_repeated_reads_do_not_add_rows(tmp_path):
    pd.DataFrame({"note": ["x"]}).to_parquet(
        tmp_path / "users_partition_1.parquet", index=False
    )
    for _ in range(3):
        engine = make_engine(tmp_path)
        engine.force_refresh()
        engine.write_parquet()
    assert engine.sql("SELECT COUNT(*) AS n FROM users")["data"][0]["n"] == 1


def test_unreadable_file_fails_queries_and_writes(seeded):
    (seeded / "users_partition_bad.parquet").write_bytes(b"not parquet")
    engine = make_engine(seeded)
    assert engine.force_refresh() is False
    assert not engine.query_engine.execute_sql_direct_parquet(
        "SELECT * FROM users", str(seeded)
    )["success"]
    before = sorted(seeded.glob("users_partition_*"))
    with pytest.raises(RuntimeError, match="users"):
        engine.enqueue_upsert(1, {"name": "Anne"})
    assert sorted(seeded.glob("users_partition_*")) == before


def test_direct_query_reports_a_bad_directory(seeded):
    engine = make_engine(seeded)
    result = engine.query_engine.execute_sql_direct_parquet(
        "SELECT 1", str(seeded / "users.parquet")
    )
    assert not result["success"] and result["error"]


def test_old_queue_objects_are_not_restored_as_tables(tmp_path, fake_s3):  # noqa: F811
    for name in ("users_1755775554427_upsert.parquet",
                 "users_1798047582159770908_f254d3e1_delete.parquet"):
        fake_s3.objects[name] = b"old queue copy"
    fake_s3.objects["users.parquet"] = b"table"
    s3_manager(tmp_path).sync_once()
    assert [p.name for p in tmp_path.glob("*.parquet")] == ["users.parquet"]
    assert len(fake_s3.objects) == 3  # left in the bucket


def test_partial_load_does_not_overwrite_the_export(seeded):
    engine = make_engine(seeded)
    engine.force_refresh()
    export = seeded / "consolidated" / "users.parquet"
    before = export.read_bytes()
    pd.DataFrame({"id": [3], "name": ["Cy"], "age": [5]}).to_parquet(
        seeded / "users_partition_new.parquet", index=False)
    (seeded / "users_partition_bad.parquet").write_bytes(b"not parquet")
    assert engine.force_refresh() is False
    engine.write_parquet()
    assert export.read_bytes() == before


def test_write_stops_when_the_whole_load_fails(seeded, monkeypatch):
    engine = make_engine(seeded)
    engine.force_refresh()

    def fail():
        raise OSError("disk gone")

    monkeypatch.setattr(engine.cache_manager, "get_table_names", fail)
    with pytest.raises(RuntimeError, match="users"):
        engine.enqueue_upsert(1, {"name": "Anne"})
    assert not list(seeded.glob("users_partition_*"))


def test_write_stops_when_the_data_directory_disappears(seeded):
    engine = make_engine(seeded)
    engine.force_refresh()
    moved = seeded.parent / (seeded.name + "_moved")
    seeded.rename(moved)
    with pytest.raises(RuntimeError, match="users"):
        engine.enqueue_upsert(1, {"name": "Anne"})
    assert not seeded.exists()
