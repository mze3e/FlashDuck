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
