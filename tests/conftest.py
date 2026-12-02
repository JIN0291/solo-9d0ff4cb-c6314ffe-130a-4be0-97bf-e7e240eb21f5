"""Shared pytest fixtures."""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from app.main import create_app


@pytest.fixture
def client():
    """Full app with the default deterministic sample backend."""
    app = create_app()  # default built-in deterministic sample backend
    with TestClient(app) as c:
        yield c
