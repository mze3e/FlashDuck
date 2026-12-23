"""Places a store can be copied to: an S3 bucket or a folder.

Both support the two conditional writes the replica depends on: create only if
absent, and replace only if unchanged.
"""

from __future__ import annotations

import hashlib
import os
import time
import uuid
from email.utils import parsedate_to_datetime
from pathlib import Path


class Exists(Exception):
    """A conditional write was refused."""


class FolderRemote:
    def __init__(self, root: str | os.PathLike):
        self.root = Path(root)
        self.url = str(self.root)

    def _path(self, key: str) -> Path:
        return self.root / key

    def put(self, key: str, data: bytes, if_absent: bool = False, if_match: str | None = None) -> str:
        path = self._path(key)
        path.parent.mkdir(parents=True, exist_ok=True)
        temp = path.parent / f".{uuid.uuid4().hex}.tmp"
        with open(temp, "wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        try:
            if if_absent:
                try:
                    os.link(temp, path)
                except FileExistsError:
                    raise Exists(key) from None
            else:
                if if_match is not None and self._etag(path) != if_match:
                    raise Exists(key)
                os.replace(temp, path)
        finally:
            temp.unlink(missing_ok=True)
        return hashlib.md5(data).hexdigest()

    @staticmethod
    def _etag(path: Path) -> str | None:
        try:
            return hashlib.md5(path.read_bytes()).hexdigest()
        except FileNotFoundError:
            return None

    def get(self, key: str) -> bytes | None:
        try:
            return self._path(key).read_bytes()
        except FileNotFoundError:
            return None

    def stat(self, key: str) -> tuple[bytes, str, float] | None:
        """Return ``(data, etag, age_in_seconds)``."""
        data = self.get(key)
        if data is None:
            return None
        age = time.time() - self._path(key).stat().st_mtime
        return data, hashlib.md5(data).hexdigest(), age

    def list(self, prefix: str) -> dict[str, int]:
        folder = self._path(prefix)
        if not folder.is_dir():
            return {}
        return {
            p.relative_to(self.root).as_posix(): p.stat().st_size
            for p in folder.rglob("*")
            if p.is_file() and not p.name.startswith(".")
        }

    def delete(self, key: str) -> None:
        self._path(key).unlink(missing_ok=True)


class S3Remote:
    def __init__(self, url: str, client=None, endpoint_url: str | None = None):
        bucket, _, prefix = url.removeprefix("s3://").partition("/")
        if not bucket:
            raise ValueError(f"No bucket in {url!r}")
        self.url = url
        self.bucket = bucket
        self.prefix = prefix.strip("/") + "/" if prefix.strip("/") else ""
        if client is None:
            import boto3
            from botocore.config import Config

            client = boto3.client(
                "s3",
                endpoint_url=endpoint_url,
                config=Config(
                    retries={"max_attempts": 5, "mode": "standard"},
                    connect_timeout=10,
                    read_timeout=60,
                ),
            )
        self.client = client

    def put(self, key: str, data: bytes, if_absent: bool = False, if_match: str | None = None) -> str:
        from botocore.exceptions import ClientError

        kwargs = {}
        if if_absent:
            kwargs["IfNoneMatch"] = "*"
        if if_match is not None:
            kwargs["IfMatch"] = if_match
        try:
            reply = self.client.put_object(Bucket=self.bucket, Key=self.prefix + key, Body=data, **kwargs)
        except ClientError as exc:
            status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
            # 409 is S3's answer to two conditional writes racing each other.
            if (if_absent or if_match) and status in (404, 409, 412):
                raise Exists(key) from exc
            raise
        return reply["ETag"]

    def _get_object(self, key: str):
        from botocore.exceptions import ClientError

        try:
            return self.client.get_object(Bucket=self.bucket, Key=self.prefix + key)
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") in ("NoSuchKey", "404"):
                return None
            raise

    def get(self, key: str) -> bytes | None:
        reply = self._get_object(key)
        return None if reply is None else reply["Body"].read()

    def stat(self, key: str) -> tuple[bytes, str, float] | None:
        """Return ``(data, etag, age_in_seconds)``, aged by the server's clock."""
        reply = self._get_object(key)
        if reply is None:
            return None
        date = reply["ResponseMetadata"]["HTTPHeaders"].get("date")
        now = parsedate_to_datetime(date).timestamp() if date else time.time()
        return reply["Body"].read(), reply["ETag"], now - reply["LastModified"].timestamp()

    def list(self, prefix: str) -> dict[str, int]:
        pages = self.client.get_paginator("list_objects_v2").paginate(
            Bucket=self.bucket, Prefix=self.prefix + prefix
        )
        return {
            item["Key"][len(self.prefix):]: item["Size"]
            for page in pages
            for item in page.get("Contents", [])
        }

    def delete(self, key: str) -> None:
        self.client.delete_object(Bucket=self.bucket, Key=self.prefix + key)


def open_remote(target, endpoint_url: str | None = None):
    """Turn an ``s3://`` URL, a folder path or a remote object into a remote."""
    if isinstance(target, (FolderRemote, S3Remote)):
        return target
    if str(target).startswith("s3://"):
        return S3Remote(str(target), endpoint_url=endpoint_url)
    return FolderRemote(target)
