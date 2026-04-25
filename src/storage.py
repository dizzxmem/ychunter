"""Persistent JSON storage — settings + accounts."""
from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

DATA_FILE = Path("data/config.json")

DEFAULT_SETTINGS: dict[str, Any] = {
    # display
    "show_errors":     False,    # show errors block in account view
    "update_interval": 300.0,    # live UI refresh: 5 min default

    # notifications (Telegram)
    "notify_found":    True,
    "notify_errors":   False,    # ping admins when a hunter crashes

    # hunter behaviour
    "concurrency":     2,        # parallel IP requests per running hunter
    "max_attempts":    0,        # auto-stop after N attempts (0 = unlimited)
}

_lock = asyncio.Lock()


def _read() -> dict:
    if DATA_FILE.exists():
        try:
            return json.loads(DATA_FILE.read_text(encoding="utf-8"))
        except Exception:
            pass
    return {"settings": DEFAULT_SETTINGS.copy(), "accounts": []}


def _write(data: dict) -> None:
    DATA_FILE.parent.mkdir(parents=True, exist_ok=True)
    tmp = DATA_FILE.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2),
                   encoding="utf-8")
    tmp.replace(DATA_FILE)


# ── Settings ───────────────────────────────────────────────

async def get_settings() -> dict:
    async with _lock:
        d = _read()
        return {**DEFAULT_SETTINGS, **d.get("settings", {})}


async def update_setting(key: str, value: Any) -> None:
    async with _lock:
        d = _read()
        s = d.get("settings", {})
        s[key] = value
        d["settings"] = s
        _write(d)


# ── Accounts ───────────────────────────────────────────────

async def get_accounts() -> list[dict]:
    async with _lock:
        return list(_read().get("accounts", []))


async def get_account(name: str) -> dict | None:
    async with _lock:
        for a in _read().get("accounts", []):
            if a["name"] == name:
                return dict(a)
    return None


async def upsert_account(account: dict) -> None:
    async with _lock:
        d = _read()
        accs = d.get("accounts", [])
        for i, a in enumerate(accs):
            if a["name"] == account["name"]:
                accs[i] = account
                d["accounts"] = accs
                _write(d)
                return
        accs.append(account)
        d["accounts"] = accs
        _write(d)


async def delete_account(name: str) -> None:
    async with _lock:
        d = _read()
        d["accounts"] = [a for a in d.get("accounts", []) if a["name"] != name]
        _write(d)


async def rename_account(old: str, new_acc: dict) -> None:
    async with _lock:
        d = _read()
        d["accounts"] = [new_acc if a["name"] == old else a
                         for a in d.get("accounts", [])]
        _write(d)
