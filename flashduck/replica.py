"""Copy a store to a remote, restore it, and keep two writers apart.

Layout in the remote::

    data/...                       DuckLake data files, never changed once written
    catalog/<seq>-<writer>.gz      a copy of the SQLite catalog
    manifests/<seq>.json           the catalog copy and data files that make up <seq>
    lock.json                      who is writing

A manifest is written last and only if absent. That write is what makes a save
durable, and it fails for a second writer that lost track of the first.
"""

from __future__ import annotations

import gzip
import hashlib
import json
import logging
import os
import shutil
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

from .errors import FencedError, FlashDuckError, LockedError
from .remote import Exists

log = logging.getLogger(__name__)

CATALOG = "catalog.sqlite"
DATA = "data"
FORMAT = 1


def check_data_folder(path: Path) -> None:
    """Refuse a ``data`` folder holding other files: compaction would delete them."""
    data = path / DATA
    if data.is_dir():
        other = [p for p in data.rglob("*") if p.is_file() and not p.name.startswith("ducklake-")]
        if other:
            raise FlashDuckError(f"{data} holds other files, such as {other[0].name}; use an empty folder")


def manifest_key(seq: int) -> str:
    return f"manifests/{seq:020d}.json"


def sequences(remote) -> list[int]:
    return sorted(int(Path(key).stem) for key in remote.list("manifests/"))


def read_manifest(remote, seq: int | None = None) -> dict | None:
    """The manifest numbered ``seq``, or the newest one."""
    if seq is None:
        known = sequences(remote)
        if not known:
            return None
        seq = known[-1]
    raw = remote.get(manifest_key(seq))
    if raw is None:
        return None
    manifest = json.loads(raw)
    if manifest.get("format") != FORMAT:
        raise FlashDuckError(f"Manifest {seq} was written by a newer FlashDuck")
    return manifest


class Publisher:
    """Uploads snapshots of one store to one remote."""

    def __init__(self, remote, writer: str, keep_latest: int = 50, keep_days: int = 30):
        self.remote = remote
        self.writer = writer
        self.keep_latest = keep_latest
        self.keep_days = keep_days
        latest = read_manifest(remote)
        self.seq = latest["seq"] if latest else 0
        self._uploaded = remote.list(f"{DATA}/")
        self._hashes: dict[str, str] = {}
        self._since_prune = 0
        # Manifests never change, so each is downloaded at most once.
        self._manifests: dict[int, dict] = {}

    def publish(self, catalog_copy: bytes, files: dict[str, Path], snapshot_id: int) -> dict:
        """Upload data files, then the catalog copy, then the manifest."""
        seq = self.seq + 1
        entries = []
        for name, path in sorted(files.items()):
            key = f"{DATA}/{name}"
            size = path.stat().st_size
            if self._uploaded.get(key) != size or key not in self._hashes:
                body = path.read_bytes()
                self._hashes[key] = hashlib.sha256(body).hexdigest()
                if self._uploaded.get(key) != size:
                    self.remote.put(key, body)
                    self._uploaded[key] = size
            entries.append({"path": name, "size": size, "sha256": self._hashes[key]})

        packed = gzip.compress(catalog_copy, compresslevel=1)
        catalog_key = f"catalog/{seq:020d}-{self.writer}.gz"
        self.remote.put(catalog_key, packed)
        manifest = {
            "format": FORMAT,
            "seq": seq,
            "writer": self.writer,
            "snapshot_id": snapshot_id,
            "created_at": datetime.now(timezone.utc).isoformat(),
            "catalog": {"key": catalog_key, "sha256": hashlib.sha256(packed).hexdigest()},
            "files": entries,
        }
        body = json.dumps(manifest).encode()
        try:
            self.remote.put(manifest_key(seq), body, if_absent=True)
        except Exists:
            # A retried upload that had in fact succeeded is not another writer.
            if self.remote.get(manifest_key(seq)) != body:
                raise FencedError(
                    f"Another writer has published to {self.remote.url}. "
                    "Close this store and restore it before writing again."
                ) from None
        self.seq = seq
        self._manifests[seq] = manifest
        self._since_prune += 1
        if self._since_prune >= 20:
            self._since_prune = 0
            try:
                self.prune()
            except Exception:
                # Old copies staying behind is harmless; the save succeeded.
                log.warning("Could not remove old copies", exc_info=True)
        return manifest

    def prune(self) -> None:
        """Keep the newest copies, plus the last copy of each recent day."""
        holder = self.remote.get(RemoteLock.KEY)
        if holder is not None and json.loads(holder)["writer"] != self.writer:
            return  # another server has taken over and may be uploading
        known = sequences(self.remote)
        for seq in known:
            if seq not in self._manifests:
                self._manifests[seq] = read_manifest(self.remote, seq)
        manifests = self._manifests
        keep = set(known[-self.keep_latest:])
        last_of_day: dict[str, int] = {}
        for seq in known:
            last_of_day[manifests[seq]["created_at"][:10]] = seq
        keep.update(seq for _, seq in sorted(last_of_day.items())[-self.keep_days:])
        for seq in known:
            if seq not in keep:
                self.remote.delete(manifest_key(seq))
                self.remote.delete(self._manifests.pop(seq)["catalog"]["key"])
        needed = {f"{DATA}/{f['path']}" for seq in keep for f in manifests[seq]["files"]}
        for key in list(self.remote.list(f"{DATA}/")):
            if key not in needed:
                self.remote.delete(key)
                self._uploaded.pop(key, None)


def restore(remote, path: Path, seq: int | None = None) -> dict:
    """Rebuild a store folder from a remote. ``path`` must not hold a catalog."""
    if (path / CATALOG).exists():
        raise FlashDuckError(f"{path} already holds a store; restore into an empty folder")
    check_data_folder(path)
    manifest = read_manifest(remote, seq)
    if manifest is None:
        raise FlashDuckError(f"No copy {'' if seq is None else seq} found at {remote.url}")

    def fetch(key: str, sha256: str) -> bytes:
        body = remote.get(key)
        if body is None or hashlib.sha256(body).hexdigest() != sha256:
            raise FlashDuckError(f"{key} is missing or damaged in {remote.url}")
        return body

    staging = path / f".restore-{uuid.uuid4().hex}"
    try:
        (staging / DATA).mkdir(parents=True)
        for entry in manifest["files"]:
            target = staging / DATA / entry["path"]
            if not target.resolve().is_relative_to((staging / DATA).resolve()):
                raise FlashDuckError(f"Unsafe file name in manifest: {entry['path']}")
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(fetch(f"{DATA}/{entry['path']}", entry["sha256"]))
        catalog = gzip.decompress(fetch(manifest["catalog"]["key"], manifest["catalog"]["sha256"]))
        (staging / CATALOG).write_bytes(catalog)
        shutil.rmtree(path / DATA, ignore_errors=True)
        os.replace(staging / DATA, path / DATA)
        # The catalog goes last: its presence marks a complete store.
        os.replace(staging / CATALOG, path / CATALOG)
    finally:
        shutil.rmtree(staging, ignore_errors=True)
    return manifest


class RemoteLock:
    """A lease in the remote, renewed while the store is open.

    The lease keeps a second server from starting. The manifest's write-if-absent
    is what protects the data if a lease is ever lost.
    """

    KEY = "lock.json"

    def __init__(self, remote, writer: str, ttl: float = 60.0):
        self.remote = remote
        self.writer = writer
        self.ttl = ttl
        self._etag: str | None = None
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def _body(self) -> bytes:
        # The timestamp makes each renewal a different object.
        return json.dumps({"writer": self.writer, "renewed": time.time(), "ttl": self.ttl}).encode()

    def acquire(self, take_over: bool = False) -> None:
        try:
            try:
                self._etag = self.remote.put(self.KEY, self._body(), if_absent=True)
            except Exists:
                found = self.remote.stat(self.KEY)
                if found is None:
                    self._etag = self.remote.put(self.KEY, self._body(), if_absent=True)
                else:
                    data, etag, age = found
                    holder = json.loads(data)
                    if not (take_over or holder["writer"] == self.writer or age > holder["ttl"]):
                        raise LockedError(
                            f"{self.remote.url} is in use by another server (seen {age:.0f}s ago). "
                            f"If it has stopped, wait {holder['ttl']:.0f}s or take over."
                        )
                    self._etag = self.remote.put(self.KEY, self._body(), if_match=etag)
        except Exists:
            raise LockedError(f"Another server has just taken {self.remote.url}") from None
        self._thread = threading.Thread(target=self._renew, daemon=True)
        self._thread.start()

    def _renew(self) -> None:
        while not self._stop.wait(self.ttl / 3):
            try:
                self._etag = self.remote.put(self.KEY, self._body(), if_match=self._etag)
            except Exists:
                log.error("Lost the lock on %s to another server", self.remote.url)
                return
            except Exception:
                log.warning("Could not renew the lock on %s", self.remote.url, exc_info=True)

    def release(self) -> None:
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=5)
        try:
            found = self.remote.stat(self.KEY)
            if found and json.loads(found[0])["writer"] == self.writer:
                self.remote.delete(self.KEY)
        except Exception:
            log.warning("Could not release the lock on %s", self.remote.url, exc_info=True)
