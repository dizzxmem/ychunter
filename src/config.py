"""Read bot token + admin IDs from .env."""
import os
from dotenv import load_dotenv

load_dotenv()


def get_bot_token() -> str:
    t = os.environ.get("BOT_TOKEN", "").strip()
    if not t:
        raise ValueError("BOT_TOKEN не задан в .env")
    return t


def get_admin_ids() -> set[int]:
    raw = os.environ.get("ADMIN_IDS", "").strip()
    if not raw:
        raise ValueError("ADMIN_IDS не задан в .env")
    out: set[int] = set()
    for p in raw.replace(";", ",").split(","):
        p = p.strip()
        if p:
            try:
                out.add(int(p))
            except ValueError:
                pass
    if not out:
        raise ValueError("ADMIN_IDS пустой")
    return out
