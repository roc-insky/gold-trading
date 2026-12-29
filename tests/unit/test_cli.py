"""Unit tests for the ``gridbot`` administration CLI."""

import asyncio
import json
import stat
import subprocess
import sys

from cryptography.fernet import Fernet

from gridbot.cli import main
from gridbot.config import get_settings
from gridbot.security import verify_password


def test_gen_master_key_creates_fernet_file_0600(tmp_path):
    p = tmp_path / "master.key"
    assert main(["gen-master-key", "--path", str(p)]) == 0
    assert stat.S_IMODE(p.stat().st_mode) == 0o600
    Fernet(p.read_bytes())  # 合法密钥
    assert main(["gen-master-key", "--path", str(p)]) == 1


def test_gen_master_key_force_overwrites_existing_file(tmp_path):
    p = tmp_path / "master.key"
    assert main(["gen-master-key", "--path", str(p)]) == 0
    first = p.read_bytes()
    assert main(["gen-master-key", "--path", str(p), "--force"]) == 0
    second = p.read_bytes()
    assert stat.S_IMODE(p.stat().st_mode) == 0o600
    Fernet(second)
    assert first != second


def test_hash_password_outputs_verifiable_hash(capsys):
    assert main(["hash-password", "--password", "pw123456"]) == 0
    out = capsys.readouterr().out.strip()
    assert verify_password(out, "pw123456")


def test_hash_password_prompts_when_password_missing(monkeypatch, capsys):
    monkeypatch.setattr("gridbot.cli.getpass.getpass", lambda prompt="": "prompted-pw")
    assert main(["hash-password"]) == 0
    out = capsys.readouterr().out.strip()
    assert verify_password(out, "prompted-pw")


def test_create_user_writes_json_0600(tmp_path):
    p = tmp_path / "user.json"
    assert (
        main(["create-user", "--file", str(p), "--username", "admin", "--password", "pw123456"])
        == 0
    )
    assert stat.S_IMODE(p.stat().st_mode) == 0o600
    assert json.loads(p.read_text())["username"] == "admin"
    assert verify_password(json.loads(p.read_text())["password_hash"], "pw123456")


def test_create_user_prompts_for_password_and_defaults_username(tmp_path, monkeypatch):
    p = tmp_path / "user.json"
    monkeypatch.setattr("gridbot.cli.getpass.getpass", lambda prompt="": "pw123456")
    assert main(["create-user", "--file", str(p)]) == 0
    assert stat.S_IMODE(p.stat().st_mode) == 0o600
    data = json.loads(p.read_text())
    assert data["username"] == get_settings().web_user
    assert verify_password(data["password_hash"], "pw123456")


def test_init_db_runs_alembic_upgrade(monkeypatch):
    calls = []

    def fake_run(args, check=False, **kwargs):
        calls.append((args, check))
        return subprocess.CompletedProcess(args, 0)

    monkeypatch.setattr("gridbot.cli.subprocess.run", fake_run)
    assert main(["init-db"]) == 0
    assert calls == [([sys.executable, "-m", "alembic", "upgrade", "head"], True)]


def test_init_db_returns_one_when_alembic_fails(monkeypatch):
    def fake_run(args, check=False, **kwargs):
        raise subprocess.CalledProcessError(1, args)

    monkeypatch.setattr("gridbot.cli.subprocess.run", fake_run)
    assert main(["init-db"]) == 1


def test_run_web_delegates_to_web_entrypoint(monkeypatch):
    import gridbot.web.__main__ as web_main

    calls = []
    monkeypatch.setattr(web_main, "main", lambda: calls.append(True))
    assert main(["run-web"]) == 0
    assert calls == [True]


def test_run_engine_runs_engine_with_settings(monkeypatch):
    """The CLI drives ``Engine.run`` through the event loop with current settings."""
    ran = []

    class FakeEngine:
        def __init__(self, settings):
            self.settings = settings

        async def run(self):
            await asyncio.sleep(0)
            ran.append(self.settings)

    monkeypatch.setattr("gridbot.engine.app.Engine", FakeEngine)
    monkeypatch.setattr("gridbot.cli.configure_logging", lambda level: None)
    assert main(["run-engine"]) == 0
    assert len(ran) == 1
    assert isinstance(ran[0], type(get_settings()))
