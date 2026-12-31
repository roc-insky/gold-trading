from decimal import Decimal

import pytest
from pydantic import ValidationError

from gridbot.config import Settings


def test_settings_env_override(monkeypatch):
    monkeypatch.setenv("GRIDBOT_DATABASE_URL", "postgresql+asyncpg://u:p@h:5432/db")
    monkeypatch.setenv("GRIDBOT_WEB_PORT", "9090")
    s = Settings(_env_file=None)
    assert s.database_url == "postgresql+asyncpg://u:p@h:5432/db"
    assert s.web_port == 9090
    assert s.client_oid_prefix == "gbot"
    assert s.cookie_secure is True
    assert s.paper_initial_usdt == Decimal("100")


def test_paper_fee_rate_defaults_to_ten_basis_points(monkeypatch):
    monkeypatch.delenv("GRIDBOT_PAPER_FEE_RATE", raising=False)
    assert Settings(_env_file=None).paper_fee_rate == Decimal("0.001")


def test_paper_fee_rate_env_override_can_disable_fee(monkeypatch):
    monkeypatch.setenv("GRIDBOT_PAPER_FEE_RATE", "0")
    assert Settings(_env_file=None).paper_fee_rate == Decimal("0")
    monkeypatch.setenv("GRIDBOT_PAPER_FEE_RATE", "0.05")
    assert Settings(_env_file=None).paper_fee_rate == Decimal("0.05")


@pytest.mark.parametrize("raw", ["-0.001", "0.051", "nan", "inf"])
def test_paper_fee_rate_rejects_out_of_range_values(monkeypatch, raw):
    monkeypatch.setenv("GRIDBOT_PAPER_FEE_RATE", raw)
    with pytest.raises(ValidationError):
        Settings(_env_file=None)
