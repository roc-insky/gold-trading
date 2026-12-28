from decimal import Decimal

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
