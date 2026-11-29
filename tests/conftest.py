"""Shared pytest fixtures."""

import hashlib
import os
import sys
import tempfile

import pytest
from fastapi.testclient import TestClient

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from wsbackend.main import create_app  # noqa: E402
from wsbackend.store import Store  # noqa: E402


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


@pytest.fixture()
def tmp_ws(tmp_path):
    return os.path.join(str(tmp_path), "ws")


@pytest.fixture()
def store(tmp_ws):
    return Store(tmp_ws)


@pytest.fixture()
def client(tmp_ws):
    app = create_app(tmp_ws)
    with TestClient(app) as c:
        yield c


@pytest.fixture()
def ws_root(tmp_ws):
    return tmp_ws
