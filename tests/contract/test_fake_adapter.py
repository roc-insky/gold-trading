"""FakeAdapter must satisfy the adapter contract."""

from __future__ import annotations

import pytest

from tests.contract.adapter_contract import AdapterContract
from tests.support.fake_adapter import FakeAdapter


class TestFakeAdapterContract(AdapterContract):
    @pytest.fixture
    async def adapter(self):
        a = FakeAdapter()
        await a.start()
        yield a
        await a.close()
