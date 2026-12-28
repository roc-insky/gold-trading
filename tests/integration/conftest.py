"""Shared fixtures for integration tests that need PostgreSQL."""

from __future__ import annotations

import os
from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from gridbot.db.models import Base
from gridbot.db.session import create_session_factory

DEFAULT_TEST_URL = "postgresql+asyncpg://localhost:5432/gridbot_test"


@pytest.fixture
async def db_engine():
    """Create an isolated schema per test and drop it afterwards."""
    url = os.environ.get("GRIDBOT_TEST_DATABASE_URL", DEFAULT_TEST_URL)
    schema = f"t_{uuid4().hex[:10]}"

    admin = create_async_engine(url, isolation_level="AUTOCOMMIT")
    async with admin.connect() as conn:
        await conn.execute(text(f'CREATE SCHEMA "{schema}"'))

    engine = create_async_engine(
        url,
        connect_args={"server_settings": {"search_path": schema}},
    )
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    try:
        yield engine
    finally:
        await engine.dispose()
        async with admin.connect() as conn:
            await conn.execute(text(f'DROP SCHEMA "{schema}" CASCADE'))
        await admin.dispose()


@pytest.fixture
async def session_factory(db_engine):
    return create_session_factory(db_engine)
