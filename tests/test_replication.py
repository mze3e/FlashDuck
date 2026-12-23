from __future__ import annotations

import shutil

import pytest

from flashduck import (
    DivergedError,
    FencedError,
    FlashDuckError,
    LockedError,
    NotConfirmedError,
    Store,
    replica,
)
from flashduck.remote import open_remote


def _open(path, remote, **options):
    url, endpoint = remote
    return Store.open(path, url, endpoint_url=endpoint, **options)


def _seed(store, count=3):
    store.create_table("t", {"id": "INTEGER", "v": "VARCHAR"}, "id")
    for i in range(count):
        store.insert("t", {"id": i, "v": "x"})


def _count(store):
    return store.query("SELECT count(*) AS n FROM t")[0]["n"]


def test_restore_on_a_clean_machine(tmp_path, remote):
    with _open(tmp_path / "a", remote) as store:
        _seed(store, 30)
        store.compact()  # puts rows into data files as well as the catalog
        store.insert("t", {"id": 100, "v": "after"})
    shutil.rmtree(tmp_path / "a")
    Store.restore(tmp_path / "b", remote[0], endpoint_url=remote[1])
    with Store.open(tmp_path / "b") as store:
        assert _count(store) == 31
        store.insert("t", {"id": 101, "v": "y"})


def test_an_empty_folder_restores_itself(tmp_path, remote):
    with _open(tmp_path / "a", remote) as store:
        _seed(store)
    with _open(tmp_path / "b", remote) as store:
        assert _count(store) == 3


def test_a_second_server_is_refused_while_the_first_runs(tmp_path, remote):
    with _open(tmp_path / "a", remote) as store:
        _seed(store)
        with pytest.raises(LockedError):
            _open(tmp_path / "b", remote)


def test_a_superseded_writer_cannot_save(tmp_path, remote):
    first = _open(tmp_path / "a", remote)
    _seed(first)
    second = _open(tmp_path / "b", remote, take_over=True)
    second.insert("t", {"id": 10, "v": "second"})
    with pytest.raises(FencedError):
        first.insert("t", {"id": 11, "v": "first"})
    with pytest.raises(FencedError):
        first.insert("t", {"id": 12, "v": "first"})
    first.close()
    second.close()
    with pytest.raises(DivergedError):
        _open(tmp_path / "a", remote)
    with _open(tmp_path / "c", remote) as store:
        assert [r["id"] for r in store.query("SELECT id FROM t ORDER BY id")] == [0, 1, 2, 10]


def test_a_folder_that_fell_behind_is_refused(tmp_path, remote):
    with _open(tmp_path / "a", remote) as store:
        _seed(store)
    shutil.copytree(tmp_path / "a", tmp_path / "old")
    with _open(tmp_path / "a", remote) as store:
        store.insert("t", {"id": 10, "v": "newer"})
    with pytest.raises(DivergedError):
        _open(tmp_path / "old", remote)


def test_failed_upload_is_reported_and_sent_later(tmp_path, remote, monkeypatch):
    with _open(tmp_path / "a", remote) as store:
        _seed(store)

        def offline(*args, **kwargs):
            raise OSError("network down")

        with monkeypatch.context() as patch:
            patch.setattr(store.remote, "put", offline)
            with pytest.raises(NotConfirmedError):
                store.insert("t", {"id": 10, "v": "queued"})
            assert _count(store) == 4  # saved here, so it must not be repeated
        store.flush()
    with _open(tmp_path / "b", remote) as store:
        assert _count(store) == 4


def test_async_durability_uploads_on_close(tmp_path, remote):
    with _open(tmp_path / "a", remote, durability="async", async_interval=600) as store:
        _seed(store)
    with _open(tmp_path / "b", remote) as store:
        assert _count(store) == 3


def test_damaged_copy_is_not_restored(tmp_path):
    with Store.open(tmp_path / "a", tmp_path / "remote") as store:
        _seed(store)
    catalog = sorted((tmp_path / "remote" / "catalog").iterdir())[-1]
    catalog.write_bytes(b"damaged")
    with pytest.raises(FlashDuckError, match="damaged"):
        Store.restore(tmp_path / "b", tmp_path / "remote")
    assert not (tmp_path / "b" / replica.CATALOG).exists()


def test_backup_and_point_in_time_restore(tmp_path, remote):
    url, endpoint = remote
    backups = str(tmp_path / "backups")
    with _open(tmp_path / "a", remote) as store:
        _seed(store)
        first = store.backup(backups)
        store.insert("t", {"id": 10, "v": "later"})
        store.backup(backups)
        with pytest.raises(FlashDuckError):
            store.backup(url, endpoint_url=endpoint)
    Store.restore(tmp_path / "b", backups, copy=first)
    with Store.open(tmp_path / "b") as store:
        assert _count(store) == 3
        assert store.remote is None  # an old copy does not write back by itself


def test_pruning_keeps_what_the_newest_copies_need(tmp_path, remote):
    url, endpoint = remote
    with _open(tmp_path / "a", remote) as store:
        _seed(store)
        for i in range(5):
            store.insert("t", [{"id": 100 * (i + 1) + n, "v": "y"} for n in range(20)])
            store.compact(keep_days=0)
        store._publisher.keep_latest = 2
        store._publisher.keep_days = 1
        store._publisher.prune()
        kept = replica.sequences(store.remote)
        assert len(kept) == 2
    target = open_remote(url, endpoint)
    needed = {f"data/{f['path']}" for seq in replica.sequences(target)
              for f in replica.read_manifest(target, seq)["files"]}
    assert set(target.list("data/")) == needed
    with _open(tmp_path / "b", remote) as store:
        assert _count(store) == 103
