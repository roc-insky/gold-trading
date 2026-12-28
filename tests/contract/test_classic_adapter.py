"""ClassicSpotAdapter must satisfy the shared adapter contract."""

from __future__ import annotations

import httpx
import pytest

from gridbot.execution.bitget.classic import ClassicSpotAdapter
from gridbot.execution.bitget.transport import BitgetTransport
from tests.contract.adapter_contract import AdapterContract
from tests.contract.fake_bitget_server import FakeBitgetServer


class TestClassicAdapterContract(AdapterContract):
    @pytest.fixture
    async def adapter(self):
        server = FakeBitgetServer()
        client = httpx.AsyncClient(transport=httpx.MockTransport(server.handle))
        transport = BitgetTransport(
            api_key="AK",
            secret="sec",
            passphrase="PP",
            client=client,
            clock=lambda: 1700000000.0,
        )
        a = ClassicSpotAdapter(transport, symbols=("USDGO/USDT",))
        await a.start()
        yield a
        await a.close()
