"""S3 tests run against an in-process server unless one is named.

FLASHDUCK_TEST_S3_URL       s3://bucket/prefix on a real service
FLASHDUCK_TEST_S3_ENDPOINT  server address, if that service is not AWS

Credentials come from the usual AWS variables.
"""

from __future__ import annotations

import os
import socket
import uuid

import pytest

from flashduck import Store


@pytest.fixture(scope="session")
def s3_server():
    """``(base_url, endpoint_url)`` of an S3 service to test against."""
    url = os.environ.get("FLASHDUCK_TEST_S3_URL")
    endpoint = os.environ.get("FLASHDUCK_TEST_S3_ENDPOINT")
    if url:
        yield url.rstrip("/"), endpoint
        return
    from moto.server import ThreadedMotoServer

    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    saved = dict(os.environ)
    os.environ.update(
        AWS_ACCESS_KEY_ID="test",
        AWS_SECRET_ACCESS_KEY="test",
        AWS_DEFAULT_REGION="us-east-1",
        NO_PROXY="127.0.0.1,localhost",
    )
    os.environ.pop("AWS_SESSION_TOKEN", None)
    server = ThreadedMotoServer(port=port, verbose=False)
    server.start()
    endpoint = f"http://127.0.0.1:{port}"
    import boto3

    boto3.client("s3", endpoint_url=endpoint).create_bucket(Bucket="flashduck-test")
    try:
        yield "s3://flashduck-test", endpoint
    finally:
        server.stop()
        os.environ.clear()
        os.environ.update(saved)


@pytest.fixture
def s3(s3_server):
    """A fresh ``(remote_url, endpoint_url)``."""
    base, endpoint = s3_server
    return f"{base}/{uuid.uuid4().hex}", endpoint


@pytest.fixture(params=["folder", "s3"])
def remote(request, tmp_path):
    """``(remote, endpoint_url)`` for each kind of remote."""
    if request.param == "folder":
        return str(tmp_path / "remote"), None
    return request.getfixturevalue("s3")


@pytest.fixture
def store(tmp_path):
    with Store.open(tmp_path / "store") as opened:
        opened.create_table(
            "users",
            {"id": "INTEGER", "email": "VARCHAR", "name": "VARCHAR", "profile": "JSON"},
            key="id",
            unique=["email"],
        )
        yield opened
