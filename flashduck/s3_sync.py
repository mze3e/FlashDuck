"""S3 implementation of the SyncBase interface."""

from __future__ import annotations

import json
import os
import re
from typing import Any, Dict, List, Set, Optional

import boto3

from .sync_base import SyncBase
from .config import Config


# Copies of queued writes go under this prefix. They are never downloaded: the
# same rows are already in the partition files.
PENDING_PREFIX = "_pending_writes/"

# Earlier versions put those copies at the top of the bucket. Skip them too.
OLD_QUEUE_KEY = re.compile(r"^[^/]+_(\d{13}|\d{19}_[0-9a-f]{8})_(upsert|delete)\.parquet$")


class S3SyncManager(SyncBase):
    """Synchronize local files with an S3 bucket.

    This implementation performs a one-shot synchronization when ``start``
    is called. It uploads pending writes and new local files, and downloads
    objects that are missing locally.

    A local file is deleted only if an earlier sync saw it in the bucket and it
    has since been removed there. The keys seen are recorded in a manifest
    inside ``db_root``.
    """

    def __init__(self, config: Config) -> None:
        self.config = config
        self._running = False
        self._upload_info: Dict[str, Any] = {}
        self._download_info: Dict[str, Any] = {}
        self.s3 = boto3.client(
            "s3",
            aws_access_key_id=config.aws_access_key_id,
            aws_secret_access_key=config.aws_secret_access_key,
            aws_session_token=config.aws_session_token,
            region_name=config.s3_region,
        )

    # SyncBase interface -------------------------------------------------
    def start(self) -> None:  # pragma: no cover - thin wrapper
        """Run a single synchronization cycle and mark as running."""
        self._running = True
        self.sync_once()

    def stop(self) -> None:  # pragma: no cover - thin wrapper
        """Mark the manager as stopped."""
        self._running = False

    def upload_status(self) -> Dict[str, Any]:
        return {"running": self._running, **self._upload_info}

    def download_status(self) -> Dict[str, Any]:
        return {"running": self._running, **self._download_info}

    # Internal helpers ---------------------------------------------------
    def sync_once(self) -> None:
        """Perform a single sync cycle."""
        bucket = self.config.s3_bucket
        if not bucket:
            raise ValueError("s3_bucket must be configured")

        remote = {
            key
            for key in self._list_bucket_objects(bucket)
            if not key.startswith(PENDING_PREFIX)
        }
        # Decided before any upload: an empty bucket is more likely wiped or new
        # than emptied on purpose, so nothing is deleted locally.
        may_delete = bool(remote)
        previous = self._read_manifest(bucket)
        uploaded = self._upload_pending(bucket)

        local = self._list_local_files()
        deleted: List[str] = []
        for rel in sorted(local - remote):
            if rel in previous and may_delete:
                self._delete_local(rel)
                deleted.append(rel)
            else:
                self._upload_file(bucket, self._local_path(rel), rel)
                uploaded.append(rel)
                remote.add(rel)

        downloaded = self._download_missing(bucket, remote, local)
        self._write_manifest(bucket, remote)
        self._upload_info = {"uploaded": uploaded}
        self._download_info = {"downloaded": downloaded, "deleted": deleted}

    def _list_bucket_objects(self, bucket: str) -> List[str]:
        """Return all object keys in the bucket."""
        keys: List[str] = []
        token = None
        while True:
            params = {"Bucket": bucket}
            if token:
                params["ContinuationToken"] = token
            resp = self.s3.list_objects_v2(**params)
            for obj in resp.get("Contents", []):
                keys.append(obj["Key"])
            if resp.get("IsTruncated"):
                token = resp.get("NextContinuationToken")
            else:
                break
        return keys

    def _local_path(self, key: str) -> str:
        """Map an object key to a path, refusing keys that leave ``db_root``."""
        base = os.path.abspath(self.config.db_root)
        path = os.path.abspath(os.path.join(base, key))
        if os.path.commonpath([base, path]) != base:
            raise ValueError(f"Unsafe object key: {key!r}")
        return path

    def _upload_file(self, bucket: str, path: str, key: str) -> None:
        # The modified time decides which version of a row wins, so keep it.
        metadata = {"mtime": repr(os.path.getmtime(path))}
        with open(path, "rb") as f:
            self.s3.put_object(Bucket=bucket, Key=key, Body=f, Metadata=metadata)

    def _upload_pending(self, bucket: str) -> List[str]:
        """Upload pending writes, removing each only after it is stored."""
        uploaded: List[str] = []
        pending_dir = self.config.pending_writes_dir
        if not pending_dir or not os.path.isdir(pending_dir):
            return uploaded
        for root, _, files in os.walk(pending_dir):
            for name in files:
                path = os.path.join(root, name)
                relative = os.path.relpath(path, pending_dir).replace(os.sep, "/")
                key = PENDING_PREFIX + relative
                self._upload_file(bucket, path, key)
                os.remove(path)
                uploaded.append(key)
        return uploaded

    def _list_local_files(self) -> Set[str]:
        """List object keys for files in db_root, excluding pending writes."""
        local: Set[str] = set()
        base = self.config.db_root
        pending = os.path.abspath(self.config.pending_writes_dir or "")
        for root, dirs, files in os.walk(base):
            dirs[:] = [d for d in dirs if os.path.abspath(os.path.join(root, d)) != pending]
            for name in files:
                if name.startswith(".") or name.endswith((".tmp", ".lock")):
                    continue
                rel = os.path.relpath(os.path.join(root, name), base)
                local.add(rel.replace(os.sep, "/"))
        return local

    def _download_missing(
        self, bucket: str, remote: Set[str], local_files: Set[str]
    ) -> List[str]:
        downloaded: List[str] = []
        for key in sorted(remote - local_files):
            name = key.rsplit("/", 1)[-1]
            if not name or name.startswith(".") or OLD_QUEUE_KEY.match(key):
                continue
            dest = self._local_path(key)
            os.makedirs(os.path.dirname(dest), exist_ok=True)
            response = self.s3.get_object(Bucket=bucket, Key=key)
            tmp = os.path.join(os.path.dirname(dest), f".tmp_{name}")
            with open(tmp, "wb") as f:
                f.write(response["Body"].read())
            mtime = response.get("Metadata", {}).get("mtime")
            if mtime:
                os.utime(tmp, (float(mtime), float(mtime)))
            os.replace(tmp, dest)
            downloaded.append(key)
        return downloaded

    def _delete_local(self, key: str) -> None:
        try:
            os.remove(self._local_path(key))
        except FileNotFoundError:
            pass

    def _manifest_path(self) -> str:
        return os.path.join(self.config.db_root, ".flashduck_s3_manifest.json")

    def _read_manifest(self, bucket: str) -> Set[str]:
        try:
            with open(self._manifest_path(), "r", encoding="utf-8") as f:
                return set(json.load(f).get(bucket, []))
        except (OSError, ValueError):
            return set()

    def _write_manifest(self, bucket: str, keys: Set[str]) -> None:
        os.makedirs(self.config.db_root, exist_ok=True)
        tmp = self._manifest_path() + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump({bucket: sorted(keys)}, f)
        os.replace(tmp, self._manifest_path())
