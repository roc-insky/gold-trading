"""Command-line administration entry point for GridBot."""

from __future__ import annotations

import argparse
import asyncio
import getpass
import json
import os
import subprocess
import sys
import tempfile
from contextlib import suppress
from pathlib import Path

from cryptography.fernet import Fernet

from gridbot.config import get_settings
from gridbot.logging_config import configure_logging
from gridbot.security import hash_password


def _warn(message: str) -> None:
    print(f"gridbot: {message}", file=sys.stderr)


def _read_password(prompt: str) -> str:
    try:
        return getpass.getpass(prompt)
    except (EOFError, KeyboardInterrupt):
        return ""


def _cmd_gen_master_key(args: argparse.Namespace) -> int:
    settings = get_settings()
    path = Path(args.path) if args.path else settings.master_key_file
    if args.force:
        with suppress(FileNotFoundError):
            path.unlink()
    parent = path.parent
    if parent and not parent.exists():
        try:
            parent.mkdir(parents=True, mode=0o700)
        except OSError as exc:
            _warn(f"cannot create directory {parent}: {exc}")
            return 1
        with suppress(OSError):
            os.chmod(parent, 0o700)
    try:
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    except FileExistsError:
        _warn(f"{path} already exists (use --force to overwrite)")
        return 1
    except OSError as exc:
        _warn(f"cannot create {path}: {exc}")
        return 1
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(Fernet.generate_key())
            handle.flush()
            os.fsync(handle.fileno())
        os.chmod(path, 0o600)
    except BaseException:
        with suppress(OSError):
            path.unlink()
        raise
    print(f"master key written to {path}")
    return 0


def _cmd_hash_password(args: argparse.Namespace) -> int:
    password = args.password if args.password is not None else _read_password("Password: ")
    if not password:
        _warn("password must not be empty")
        return 1
    print(hash_password(password))
    return 0


def _cmd_create_user(args: argparse.Namespace) -> int:
    settings = get_settings()
    path = Path(args.file)
    username = args.username if args.username is not None else settings.web_user
    password = args.password if args.password is not None else _read_password("Password: ")
    if not username:
        _warn("username must not be empty")
        return 1
    if not password:
        _warn("password must not be empty")
        return 1
    payload = {"username": username, "password_hash": hash_password(password)}
    parent = path.parent
    try:
        parent_existed = parent.exists()
        parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        if not parent_existed:
            with suppress(OSError):
                os.chmod(parent, 0o700)
        fd, tmp_name = tempfile.mkstemp(dir=parent, prefix=f".{path.name}.", suffix=".tmp")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                json.dump(payload, handle)
                handle.write("\n")
                handle.flush()
                os.fsync(handle.fileno())
            os.chmod(tmp_name, 0o600)
            os.replace(tmp_name, path)
        except BaseException:
            with suppress(OSError):
                os.unlink(tmp_name)
            raise
    except OSError as exc:
        _warn(f"cannot write {path}: {exc}")
        return 1
    print(f"user {username!r} written to {path}")
    return 0


def _cmd_init_db(args: argparse.Namespace) -> int:
    try:
        subprocess.run([sys.executable, "-m", "alembic", "upgrade", "head"], check=True)
    except FileNotFoundError as exc:
        _warn(f"cannot run alembic: {exc}")
        return 1
    except subprocess.CalledProcessError as exc:
        _warn(f"alembic upgrade head failed with exit code {exc.returncode}")
        return 1
    return 0


def _cmd_run_engine(args: argparse.Namespace) -> int:
    from gridbot.engine.app import Engine

    settings = get_settings()
    configure_logging(settings.log_level)
    asyncio.run(Engine(settings).run())
    return 0


def _cmd_run_web(args: argparse.Namespace) -> int:
    from gridbot.web.__main__ import main as web_main

    web_main()
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="gridbot", description="GridBot administration CLI")
    subparsers = parser.add_subparsers(dest="command", required=True)

    p = subparsers.add_parser("gen-master-key", help="generate a Fernet master key file (0600)")
    p.add_argument("--path", help="destination path (default: GRIDBOT_MASTER_KEY_FILE)")
    p.add_argument("--force", action="store_true", help="overwrite an existing key file")
    p.set_defaults(handler=_cmd_gen_master_key)

    p = subparsers.add_parser("hash-password", help="hash a password with Argon2id")
    p.add_argument("--password", help="password to hash (omit to prompt)")
    p.set_defaults(handler=_cmd_hash_password)

    p = subparsers.add_parser("create-user", help="write the web admin user file (0600)")
    p.add_argument("--file", required=True, help="path to user.json")
    p.add_argument("--username", help="admin username (default: GRIDBOT_WEB_USER)")
    p.add_argument("--password", help="password (omit to prompt)")
    p.set_defaults(handler=_cmd_create_user)

    p = subparsers.add_parser("init-db", help="apply Alembic migrations to the database")
    p.set_defaults(handler=_cmd_init_db)

    p = subparsers.add_parser("run-engine", help="run the trading engine in the foreground")
    p.set_defaults(handler=_cmd_run_engine)

    p = subparsers.add_parser("run-web", help="run the web control panel in the foreground")
    p.set_defaults(handler=_cmd_run_web)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    handler = args.handler
    return int(handler(args))


if __name__ == "__main__":
    raise SystemExit(main())
