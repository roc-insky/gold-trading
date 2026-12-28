"""PaperAdapter must satisfy the adapter contract against a real temporary schema."""

from __future__ import annotations

import os
from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from gridbot.db.models import Base
from gridbot.db.session import create_session_factory
from gridbot.execution.paper import PaperAdapter
from tests.contract.adapter_contract import AdapterContract
from tests.support.fake_market import FakeMarket

DEFAULT_TEST_URL = "postgresql+asyncpg://localhost:5432/gridbot_test"


@pytest.fixture
async def paper_session_factory():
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
        yield create_session_factory(engine)
    finally:
        await engine.dispose()
        async with admin.connect() as conn:
            await conn.execute(text(f'DROP SCHEMA "{schema}" CASCADE'))
        await admin.dispose()


@pytest.fixture
async def paper_market():
    market = FakeMarket()
    yield market
    await market.close()


class TestPaperAdapterContract(AdapterContract):
    @pytest.fixture
    async def adapter(self, paper_session_factory, paper_market):
        adapter = PaperAdapter(paper_session_factory, paper_market)
        await adapter.start()
        yield adapter
        await adapter.close()
