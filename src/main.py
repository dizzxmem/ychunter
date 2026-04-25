"""Entry point — starts the Telegram bot."""
import asyncio
import sys

from .bot import build
from .config import get_admin_ids, get_bot_token


async def _run() -> None:
    try:
        token = get_bot_token()
        admins = get_admin_ids()
    except ValueError as e:
        print(f"[fatal] {e}")
        sys.exit(1)

    bot, dp = build(token, admins)
    try:
        await dp.start_polling(bot,
                               allowed_updates=["message", "callback_query"])
    finally:
        await bot.session.close()


def main() -> None:
    try:
        asyncio.run(_run())
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
