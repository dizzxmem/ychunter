"""Telegram bot UI — single source of truth for which screen each
admin is currently viewing, so the live updater never overwrites a
sub-screen the user has navigated to.
"""
from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass
from typing import Optional

from aiogram import BaseMiddleware, Bot, Dispatcher, F, Router
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.exceptions import TelegramBadRequest, TelegramRetryAfter
from aiogram.filters import Command, CommandStart
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.types import (
    CallbackQuery,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    LinkPreviewOptions,
    Message,
)

from . import storage
from .hunter import Hunter, HState, HunterStatus, _zones_of


# ───────────────────────── Const ─────────────────────────

ZONES = ["ru-central1-a", "ru-central1-b", "ru-central1-d"]


def _zones_display(acc: dict) -> str:
    z = _zones_of(acc)
    if not z:
        return "<i>—</i>"
    if len(z) == 1:
        return f"<code>{z[0]}</code>"
    short = ", ".join(zz.split("-")[-1] for zz in z)   # a, b, d
    return f"<code>{short}</code>  ·  <i>{len(z)} зоны</i>"

SETTINGS_META: dict[str, tuple[str, type, str]] = {
    "update_interval": ("🕐 Интервал обновления, сек", float,
        "Как часто обновлять live-карточки (минимум 2, по умолчанию 300)."),
    "concurrency": ("⚡ Параллелизм (1-10)", int,
        "Сколько IP создавать параллельно на 1 хантер. Больше = быстрее, "
        "но больше нагрузка на YC API. По умолчанию 2."),
    "max_attempts": ("🛑 Лимит попыток (0 = ∞)", int,
        "Авто-стоп охоты после N попыток без находки. "
        "Полезно для контроля расходов. 0 = без лимита."),
}

IP_HINT = (
    "Введите целевой IP:\n\n"
    "<code>84.201.1.2</code>   — точный IP\n"
    "<code>51.250</code>        — префикс (начинается с)\n"
    "<code>84.*.*.2</code>     — wildcard (4 октета)\n\n"
    "💡 Несколько через запятую: <code>51.250, 158.160</code>"
)


# ───────────────────────── FSM ─────────────────────────

class AddAcc(StatesGroup):
    name      = State()
    auth_type = State()
    token     = State()
    zone      = State()
    target_ip = State()


class EditField(StatesGroup):
    waiting = State()


class EditZones(StatesGroup):
    selecting = State()


class EditSetting(StatesGroup):
    waiting = State()


# ───────────────────────── Registry ─────────────────────────

@dataclass
class Screen:
    kind: str          # "main" | "list" | "acc" | "settings"
    ref:  str = ""     # account name for "acc"
    chat_id: int = 0
    msg_id:  int = 0


_hunters: dict[str, Hunter] = {}
# Per-user CURRENT screen.  Live-updater only refreshes screens
# tracked here — sub-screens / FSM prompts are NOT tracked, so they
# never get overwritten while user navigates.
_screens: dict[int, Screen] = {}
_updater_task: Optional[asyncio.Task] = None
_supervisor_task: Optional[asyncio.Task] = None
_last_seen_state: dict[str, HState] = {}   # for notify_errors edge detection
_bot_ref: Optional[Bot] = None


async def _get_or_create_hunter(name: str) -> Optional[Hunter]:
    acc = await storage.get_account(name)
    if not acc:
        return None
    s = await storage.get_settings()
    concurrency = max(1, min(10, int(s.get("concurrency", 2))))
    h = _hunters.get(name)
    if h:
        # Refresh the cached hunter with latest stored data (in case
        # folder/zones/billing/etc. were edited since last create).
        # Safe — we never edit while running (UI blocks it).
        if not h.running:
            h.acc = acc
            h._initial_folder = (acc.get("folder_id") or "").strip()
            h._zones = _zones_of(acc) or ["ru-central1-a"]
            h.concurrency = concurrency
        return h
    h = Hunter(acc, on_found=_notify_found, concurrency=concurrency)
    _hunters[name] = h
    return h


_ADMINS: set[int] = set()


def _ok(event) -> bool:
    uid = event.from_user.id if event.from_user else 0
    return uid in _ADMINS


# ───────────────────────── Router + middleware ─────────────────────────

router = Router()


class _ErrorMw(BaseMiddleware):
    async def __call__(self, handler, event, data):
        try:
            return await handler(event, data)
        except Exception as e:
            import traceback; traceback.print_exc()
            try:
                if isinstance(event, CallbackQuery):
                    await event.answer(f"⚠ {str(e)[:150]}", show_alert=True)
            except Exception:
                pass


router.callback_query.middleware(_ErrorMw())
router.message.middleware(_ErrorMw())


# ───────────────────────── UI helpers ─────────────────────────

_HR     = "━━━━━━━━━━━━━━━━━━━━"
_HR_THIN = "─────────────────────"
_NO_PREVIEW = LinkPreviewOptions(is_disabled=True)


def _btn(text: str, data: str) -> InlineKeyboardButton:
    return InlineKeyboardButton(text=text, callback_data=data)


def _mask(t: str) -> str:
    return t[:8] + "…" + t[-4:] if len(t) > 12 else "***"


def _dur(secs: float) -> str:
    s = max(0, int(secs))
    h, r = divmod(s, 3600)
    m, sec = divmod(r, 60)
    return f"{h:02d}:{m:02d}:{sec:02d}" if h else f"{m:02d}:{sec:02d}"


def _num(n: int) -> str:
    return f"{n:,}".replace(",", " ")


def _spd(v: float) -> str:
    if v <= 0:
        return ""
    return f"{v:.1f} IP/с"


_STATE_LABEL = {
    HState.IDLE:    "⚫ Ожидание",
    HState.HUNTING: "🟢 Охота",
    HState.ROTATE:  "🆕 Новое облако",
    HState.WAITING: "⏳ Ждём удаления",
    HState.FOUND:   "✅ НАЙДЕН",
    HState.ERROR:   "❌ Ошибка",
    HState.STOPPED: "⏹ Остановлено",
}


_STATE_ICON = {
    HState.IDLE:    "⚫",
    HState.HUNTING: "🟢",
    HState.ROTATE:  "🆕",
    HState.WAITING: "⏳",
    HState.FOUND:   "✅",
    HState.ERROR:   "❌",
    HState.STOPPED: "⚫",
}


# ── screen tracking ──

def _set_screen(uid: int, kind: str, ref: str,
                chat_id: int, msg_id: int) -> None:
    _screens[uid] = Screen(kind=kind, ref=ref,
                           chat_id=chat_id, msg_id=msg_id)


def _clear_screen(uid: int) -> None:
    _screens.pop(uid, None)


# ── safe edit (never blocks long) ──

async def _safe_edit(bot: Bot, chat_id: int, msg_id: int, text: str,
                     kb: Optional[InlineKeyboardMarkup] = None) -> None:
    """Edit message; swallow 'not modified' / rate-limit; log others."""
    try:
        await bot.edit_message_text(
            text, chat_id=chat_id, message_id=msg_id,
            reply_markup=kb, link_preview_options=_NO_PREVIEW)
    except TelegramRetryAfter:
        pass
    except TelegramBadRequest as e:
        if "not modified" not in str(e).lower():
            print(f"[bot] edit: {e}")
    except Exception as e:
        print(f"[bot] edit: {e}")


async def _cb_edit(cb: CallbackQuery, text: str,
                   kb: Optional[InlineKeyboardMarkup] = None) -> None:
    """Edit the callback's message; on hard failure send a fresh reply."""
    try:
        await cb.message.edit_text(text, reply_markup=kb,
                                   link_preview_options=_NO_PREVIEW)
        return
    except TelegramBadRequest as e:
        if "not modified" in str(e).lower():
            return
    except Exception:
        pass
    # Fallback: send a new message
    try:
        await cb.message.answer(text, reply_markup=kb,
                                link_preview_options=_NO_PREVIEW)
    except Exception as e:
        print(f"[bot] cb_edit fallback: {e}")


def _valid_ip(p: str) -> bool:
    if not p.strip():
        return False
    for raw in p.split(","):
        part = raw.strip()
        if not part or " " in part:
            return False
        if "*" in part:
            octs = part.split(".")
            if len(octs) != 4:
                return False
            for x in octs:
                if x == "*":
                    continue
                try:
                    if not 0 <= int(x) <= 255:
                        return False
                except ValueError:
                    return False
    return True


# ───────────────────────── Keyboards ─────────────────────────

def kb_main(any_running: bool, any_idle: bool) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = []
    if any_idle and any_running:
        rows.append([_btn("▶️ Старт всех", "all:start"),
                     _btn("⏹ Стоп всех",   "all:stop")])
    elif any_idle:
        rows.append([_btn("▶️ Запустить все", "all:start")])
    elif any_running:
        rows.append([_btn("⏹ Остановить все", "all:stop")])
    rows.append([_btn("👥 Аккаунты",  "menu:accs"),
                 _btn("⚙️ Настройки", "menu:settings")])
    rows.append([_btn("🔄 Обновить",  "menu:main"),
                 _btn("❓ Помощь",    "menu:help")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def _kb_main_for(accounts: list[dict]) -> InlineKeyboardMarkup:
    any_running = any((h := _hunters.get(a["name"])) and h.running
                      for a in accounts)
    any_idle = any(not (h := _hunters.get(a["name"])) or not h.running
                   for a in accounts)
    return kb_main(any_running, any_idle)


def kb_accounts(accounts: list[dict]) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = []
    for a in accounts:
        h = _hunters.get(a["name"])
        if h and h.running:
            icon = _STATE_ICON.get(h.status.state, "🟢")
        elif h and h.status.state == HState.FOUND:
            icon = "✅"
        elif h and h.status.state == HState.ERROR:
            icon = "❌"
        else:
            icon = "⚫"
        suffix = ""
        if h and h.running and h.status.attempts:
            suffix = f"  ·  {_num(h.status.attempts)}"
        rows.append([_btn(f"{icon} {a['name']}{suffix}",
                          f"acc:view:{a['name']}")])
    rows.append([_btn("➕ Добавить аккаунт", "acc:add")])
    rows.append([_btn("◀ Главное меню", "menu:main")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def kb_acc_view(name: str, running: bool, found: bool) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = []
    if found:
        rows.append([_btn("🎉 Закрыть охоту", f"acc:stop:{name}")])
    elif running:
        rows.append([_btn("⏹ Стоп", f"acc:stop:{name}"),
                     _btn("🔄 Обновить", f"acc:view:{name}")])
    else:
        rows.append([_btn("▶️ Запустить охоту", f"acc:start:{name}")])

    if not running:
        # Edit panel — compact 2-col grid
        rows.append([
            _btn("🎯 Цель",    f"acc:edit:{name}:target_ip"),
            _btn("📍 Зоны",    f"acc:edit:{name}:zone"),
        ])
        rows.append([
            _btn("📛 Имя",     f"acc:edit:{name}:name"),
            _btn("🔑 Токен",   f"acc:edit:{name}:oauth_token"),
        ])
        rows.append([
            _btn("📁 Folder",  f"acc:edit:{name}:folder_id"),
            _btn("🏛 Org",     f"acc:edit:{name}:organization_id"),
        ])
        rows.append([
            _btn("💳 Billing", f"acc:edit:{name}:billing_account_id"),
            _btn("🗑 Удалить", f"acc:del:{name}"),
        ])
    rows.append([_btn("◀ Аккаунты", "menu:accs"),
                 _btn("🏠 Главная", "menu:main")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def kb_settings(s: dict) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = []

    def _val(k: str) -> str:
        v = s.get(k, '—')
        if k == "max_attempts" and v == 0:
            return "∞"
        return str(v)

    for k, meta in SETTINGS_META.items():
        rows.append([_btn(f"{meta[0]}: {_val(k)}", f"set:{k}")])

    def _toggle(key: str, label: str) -> list[InlineKeyboardButton]:
        on = bool(s.get(key))
        return [_btn(f"{'🟢 ВКЛ' if on else '⚫ ВЫКЛ'} · {label}",
                     f"toggle:{key}")]

    rows.append(_toggle("notify_found",  "Уведомления о находке"))
    rows.append(_toggle("notify_errors", "Уведомления об ошибках"))
    rows.append(_toggle("show_errors",   "Показывать ошибки в карточке"))
    rows.append([_btn("◀ Главная", "menu:main")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def kb_cancel(target: str = "menu:accs") -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [_btn("❌ Отмена", target)]])


def kb_zones_multi(prefix: str, selected: list[str],
                   cancel_to: str = "menu:accs") -> InlineKeyboardMarkup:
    """Multi-select zones with checkboxes.  prefix used for callbacks:
    `{prefix}:toggle:<zone>` and `{prefix}:done`."""
    sset = set(selected)
    rows = [[_btn(f"{'✅' if z in sset else '⚪'} {z}",
                  f"{prefix}:toggle:{z}")] for z in ZONES]
    rows.append([_btn(f"✓ Готово ({len(sset)})", f"{prefix}:done")])
    rows.append([_btn("❌ Отмена", cancel_to)])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def kb_auth_type() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [_btn("🔑 OAuth (рекомендуется)", "auth:oauth")],
        [_btn("⏱ IAM (~12 ч)",            "auth:iam")],
        [_btn("❌ Отмена", "menu:accs")],
    ])


def kb_confirm_del(name: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[[
        _btn("✅ Да, удалить", f"acc:del:{name}:yes"),
        _btn("❌ Отмена",       f"acc:view:{name}"),
    ]])


# ───────────────────────── Text builders ─────────────────────────

def txt_main(accounts: list[dict], show_errors: bool) -> str:
    running, found, errored = [], [], []
    total_attempts = total_clouds = 0
    total_speed = 0.0
    for a in accounts:
        h = _hunters.get(a["name"])
        if not h:
            continue
        total_attempts += h.status.attempts
        total_clouds   += h.status.clouds_rotated
        total_speed    += h.status.speed
        if h.status.state == HState.FOUND:
            found.append((a, h))
        elif h.status.state == HState.ERROR:
            errored.append((a, h))
        elif h.running:
            running.append((a, h))

    lines = [
        "🎯 <b>YC IP HUNTER</b>",
        _HR,
        f"👥 Всего: <b>{len(accounts)}</b>   "
        f"🟢 <b>{len(running)}</b>   "
        f"✅ <b>{len(found)}</b>" + (f"   ❌ <b>{len(errored)}</b>" if errored else ""),
    ]

    if total_attempts or total_clouds or total_speed > 0:
        chunks = []
        if total_attempts:
            chunks.append(f"🔄 <b>{_num(total_attempts)}</b>")
        if total_speed > 0:
            chunks.append(f"🚀 <b>{total_speed:.1f}</b>/с")
        if total_clouds:
            chunks.append(f"☁️ <b>{total_clouds}</b>")
        lines.append("   ".join(chunks))

    if running or found or errored:
        lines += ["", _HR_THIN]
        for a, h in running + found + errored:
            st = h.status
            icon = _STATE_ICON.get(st.state, "🟢")
            head = f"{icon} <b>{a['name']}</b>"
            tail_chunks = []
            if st.attempts:
                tail_chunks.append(f"🔄 {_num(st.attempts)}")
            spd = _spd(st.speed)
            if spd:
                tail_chunks.append(f"🚀 {spd}")
            if st.clouds_rotated:
                tail_chunks.append(f"☁️×{st.clouds_rotated}")
            if st.state == HState.WAITING and st.clouds_pending:
                tail_chunks.append(f"⏳{st.clouds_pending}")
            tail = "   ".join(tail_chunks)
            row = f"{head}   {tail}" if tail else head
            # Detail line below
            if st.state == HState.FOUND:
                row += f"\n   🎉 <code>{st.found_ip}</code>"
            elif st.state == HState.ERROR:
                err = (st.last_error or "ошибка").split("\n")[0][:80]
                row += f"\n   ⚠️ <i>{err}</i>"
            elif st.last_ip and st.last_ip != "—":
                row += f"\n   📡 <code>{st.last_ip}</code>   🎯 <code>{a['target_ip']}</code>"
            else:
                row += f"\n   🎯 <code>{a['target_ip']}</code>"
            lines.append(row)

    if not accounts:
        lines += ["", "<i>👇 Добавьте первый аккаунт через «Аккаунты»</i>"]

    return "\n".join(lines)


def txt_accs(accounts: list[dict]) -> str:
    if not accounts:
        return (f"👥 <b>АККАУНТЫ</b>\n{_HR}\n"
                "<i>Список пуст. Нажмите ➕, чтобы добавить.</i>")
    lines = [f"👥 <b>АККАУНТЫ</b> · {len(accounts)}", _HR]
    for a in accounts:
        h = _hunters.get(a["name"])
        st = h.status if h else None
        icon = _STATE_ICON.get(st.state, "⚫") if st else "⚫"
        line1 = f"{icon} <b>{a['name']}</b>  ·  🎯 <code>{a['target_ip']}</code>"

        sub = []
        if h and h.running and st.attempts:
            sub.append(f"🔄 {_num(st.attempts)}")
            spd = _spd(st.speed)
            if spd:
                sub.append(f"🚀 {spd}")
            if st.clouds_rotated:
                sub.append(f"☁️×{st.clouds_rotated}")
        elif st and st.state == HState.FOUND:
            sub.append(f"🎉 <code>{st.found_ip}</code>")
        elif st and st.state == HState.ERROR:
            sub.append("⚠️ ошибка")
        if sub:
            line1 += "\n   " + "  ".join(sub)
        lines.append(line1)
    return "\n".join(lines)


def _progress_bar(cur: int, total: int, width: int = 12) -> str:
    if total <= 0:
        return ""
    pct = min(1.0, cur / total)
    filled = int(round(pct * width))
    return "▰" * filled + "▱" * (width - filled) + f"  {int(pct*100)}%"


def txt_acc(a: dict, show_errors: bool, settings: Optional[dict] = None) -> str:
    h = _hunters.get(a["name"])
    st = h.status if h else None
    settings = settings or {}

    auth_label = "IAM" if a.get("auth_type") == "iam" else "OAuth"
    fid_raw = a.get("folder_id", "")
    folder  = f"<code>{fid_raw}</code>" if fid_raw else "<i>авто</i>"
    org     = a.get("organization_id") or "<i>авто</i>"
    billing = a.get("billing_account_id") or "<i>авто</i>"

    state_icon = _STATE_ICON.get(st.state, "⚫") if st else "⚫"
    lines = [
        f"{state_icon} <b>{a['name']}</b>",
        _HR,
        f"🎯 <code>{a['target_ip']}</code>",
        f"📍 {_zones_display(a)}",
        f"🔑 {auth_label} · <code>{_mask(a['oauth_token'])}</code>",
        f"📁 {folder}   🏛 {org}   💳 {billing}",
    ]

    if st is None or st.state == HState.IDLE:
        lines.append(f"\n<i>⏸ Охота не запущена. Нажмите ▶️ для старта.</i>")
        return "\n".join(lines)

    elapsed = time.time() - st.start_time if st.start_time else 0
    lines += ["", f"<b>{_STATE_LABEL.get(st.state, st.state)}</b>", _HR_THIN]

    # Stats line
    line = f"🔄 <b>{_num(st.attempts)}</b>"
    spd = _spd(st.speed)
    if spd:
        line += f"   🚀 <b>{spd}</b>"
    line += f"   ⏱ <b>{_dur(elapsed)}</b>"
    lines.append(line)

    # Progress bar if max_attempts is set
    cap = int(settings.get("max_attempts", 0) or 0)
    if cap > 0:
        lines.append(f"<code>{_progress_bar(st.attempts, cap)}</code>"
                     f"   {_num(st.attempts)}/{_num(cap)}")

    # Live target
    if st.last_ip and st.last_ip != "—" and st.state != HState.FOUND:
        lines.append(f"📡 последний: <code>{st.last_ip}</code>")

    # Cloud + folder
    cloud_short = (st.current_cloud or '—')[:24]
    fold_short  = (st.current_folder or '—')[:24]
    lines.append(f"☁️ <code>{cloud_short}</code>")
    lines.append(f"📂 <code>{fold_short}</code>")
    if st.clouds_rotated:
        lines.append(f"🔁 ротация: <b>{st.clouds_rotated}</b> облак(а)")

    if st.state == HState.WAITING:
        lines.append(f"\n⏳ Ожидаем удаления <b>{st.clouds_pending}</b> облак(а)")
        lines.append("<i>После очистки охота возобновится автоматически.</i>")

    if st.state == HState.FOUND:
        lines += [
            "", _HR,
            f"🎉 <b><code>{st.found_ip}</code></b>",
            f"🔒 addr: <code>{st.found_address_id}</code>",
            f"☁️ cloud: <code>{st.found_cloud_id}</code>",
            f"📁 folder: <code>{st.found_folder_id}</code>",
            "<i>IP защищён, облако сохранено.</i>",
        ]

    if st.state == HState.ERROR:
        lines += ["", f"⚠️ <code>{(st.last_error or 'нет данных')[:200]}</code>"]
    elif show_errors and (st.errors or st.last_error):
        lines.append(f"\n❌ <b>{st.errors}</b> ошибок")
        if st.last_error:
            lines.append(f"⚠️ <code>{st.last_error[:140]}</code>")

    return "\n".join(lines)


# ───────────────────────── /start ─────────────────────────

@router.message(CommandStart())
async def cmd_start(msg: Message, state: FSMContext) -> None:
    if not _ok(msg): return
    await state.clear()
    accs = await storage.get_accounts()
    s    = await storage.get_settings()
    sent = await msg.answer(txt_main(accs, s["show_errors"]),
                            reply_markup=_kb_main_for(accs),
                            link_preview_options=_NO_PREVIEW)
    _set_screen(msg.from_user.id, "main", "", sent.chat.id, sent.message_id)


@router.message(Command("cancel"))
async def cmd_cancel(msg: Message, state: FSMContext) -> None:
    if not _ok(msg): return
    await state.clear()
    await msg.answer("❌ Отменено")


HELP_TEXT = (
    f"❓ <b>YC IP HUNTER · ПОМОЩЬ</b>\n{_HR}\n"
    "Бот ищет нужный IP-адрес в Yandex Cloud, перебирая статические IP "
    "до совпадения с целью.\n\n"
    "<b>🚀 Быстрый старт</b>\n"
    "1. <code>/start</code> → 👥 Аккаунты → ➕\n"
    "2. Имя → OAuth/IAM токен → выбрать зоны → целевой IP\n"
    "3. ▶️ Запустить охоту\n\n"
    "<b>🎯 Формат цели</b>\n"
    "<code>84.201.1.2</code> — точный IP\n"
    "<code>51.250</code> — префикс (начинается с)\n"
    "<code>84.*.*.2</code> — wildcard (4 октета)\n"
    "<code>51.250, 158.160</code> — несколько вариантов\n\n"
    "<b>⚡ Состояния</b>\n"
    "🟢 Охота · перебор IP\n"
    "🆕 Создание нового облака (старое лимит)\n"
    "⏳ Ожидание удаления старых облаков\n"
    "✅ НАЙДЕН — IP защищён, облако сохранено\n"
    "❌ Ошибка — см. карточку аккаунта\n\n"
    "<b>🔑 Нужные права у токена</b>\n"
    "• <code>resource-manager.clouds.create/delete</code>\n"
    "• <code>billing.accounts.editor</code>\n"
    "• <code>vpc.admin</code>\n\n"
    "<b>⚙️ Настройки</b>\n"
    "• <b>Параллелизм</b> — IP/секунду на 1 хантер\n"
    "• <b>Лимит попыток</b> — авто-стоп для контроля расходов\n"
    "• <b>Уведомления</b> — Telegram-пинги при находке/ошибке"
)


@router.message(Command("help"))
async def cmd_help(msg: Message) -> None:
    if not _ok(msg): return
    await msg.answer(HELP_TEXT,
                     reply_markup=InlineKeyboardMarkup(inline_keyboard=[[
                         _btn("🏠 Главная", "menu:main")]]),
                     link_preview_options=_NO_PREVIEW)


@router.callback_query(F.data == "menu:help")
async def cb_help(cb: CallbackQuery, state: FSMContext) -> None:
    if not _ok(cb): return
    await state.clear()
    _clear_screen(cb.from_user.id)
    await _cb_edit(cb, HELP_TEXT,
                   InlineKeyboardMarkup(inline_keyboard=[[
                       _btn("🏠 Главная", "menu:main")]]))
    await cb.answer()


# ───────────────────────── Menu nav ─────────────────────────

@router.callback_query(F.data == "menu:main")
async def cb_main(cb: CallbackQuery, state: FSMContext) -> None:
    if not _ok(cb): return
    await state.clear()
    accs = await storage.get_accounts()
    s    = await storage.get_settings()
    await _cb_edit(cb, txt_main(accs, s["show_errors"]), _kb_main_for(accs))
    _set_screen(cb.from_user.id, "main", "",
                cb.message.chat.id, cb.message.message_id)
    await cb.answer()


@router.callback_query(F.data == "menu:accs")
async def cb_accs(cb: CallbackQuery, state: FSMContext) -> None:
    if not _ok(cb): return
    await state.clear()
    accs = await storage.get_accounts()
    await _cb_edit(cb, txt_accs(accs), kb_accounts(accs))
    _set_screen(cb.from_user.id, "list", "",
                cb.message.chat.id, cb.message.message_id)
    await cb.answer()


@router.callback_query(F.data == "all:start")
async def cb_all_start(cb: CallbackQuery) -> None:
    if not _ok(cb): return
    accs = await storage.get_accounts()
    started = 0
    for a in accs:
        h = await _get_or_create_hunter(a["name"])
        if h and not h.running and h.status.state != HState.FOUND:
            await h.start()
            started += 1
    s = await storage.get_settings()
    await _cb_edit(cb, txt_main(accs, s["show_errors"]), _kb_main_for(accs))
    _set_screen(cb.from_user.id, "main", "",
                cb.message.chat.id, cb.message.message_id)
    await cb.answer(f"▶️ Запущено: {started}" if started else "Уже всё запущено")


@router.callback_query(F.data == "all:stop")
async def cb_all_stop(cb: CallbackQuery) -> None:
    if not _ok(cb): return
    await cb.answer("⏳ Останавливаю…")
    tasks = [h.stop() for h in _hunters.values() if h.running]
    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)
    accs = await storage.get_accounts()
    s = await storage.get_settings()
    await _cb_edit(cb, txt_main(accs, s["show_errors"]), _kb_main_for(accs))
    _set_screen(cb.from_user.id, "main", "",
                cb.message.chat.id, cb.message.message_id)


# ───────────────────────── Settings ─────────────────────────

def txt_settings(s: dict) -> str:
    def _yn(k: str) -> str:
        return "🟢 ВКЛ" if s.get(k) else "⚫ ВЫКЛ"
    cap = int(s.get("max_attempts", 0) or 0)
    cap_disp = "∞" if cap == 0 else _num(cap)
    return (
        f"⚙️ <b>НАСТРОЙКИ</b>\n{_HR}\n"
        f"<b>📊 Поведение</b>\n"
        f"⚡ Параллелизм: <b>{s.get('concurrency', 2)}</b> "
        f"(параллельных IP на хантер)\n"
        f"🛑 Лимит: <b>{cap_disp}</b> попыток\n"
        f"🕐 Обновление UI: <b>{int(float(s.get('update_interval', 300)))}</b>с\n"
        f"\n<b>🔔 Уведомления</b>\n"
        f"🎯 Находка: {_yn('notify_found')}\n"
        f"❌ Ошибки: {_yn('notify_errors')}\n"
        f"\n<b>🖥 Отображение</b>\n"
        f"⚠️ Ошибки в карточке: {_yn('show_errors')}\n"
        f"\n<i>Нажмите параметр ниже для изменения.</i>"
    )


async def _render_settings(cb: CallbackQuery) -> None:
    s = await storage.get_settings()
    await _cb_edit(cb, txt_settings(s), kb_settings(s))


@router.callback_query(F.data == "menu:settings")
async def cb_settings(cb: CallbackQuery, state: FSMContext) -> None:
    if not _ok(cb): return
    await state.clear()
    await _render_settings(cb)
    _set_screen(cb.from_user.id, "settings", "",
                cb.message.chat.id, cb.message.message_id)
    await cb.answer()


@router.callback_query(F.data.startswith("toggle:"))
async def cb_toggle(cb: CallbackQuery) -> None:
    if not _ok(cb): return
    key = cb.data.split(":", 1)[1]
    if key not in ("show_errors", "notify_found", "notify_errors"):
        await cb.answer(); return
    s = await storage.get_settings()
    new = not bool(s.get(key, False))
    await storage.update_setting(key, new)
    await _render_settings(cb)
    await cb.answer("🟢 Вкл" if new else "⚫ Выкл")


@router.callback_query(F.data.startswith("set:"))
async def cb_set(cb: CallbackQuery, state: FSMContext) -> None:
    if not _ok(cb): return
    key = cb.data[4:]
    meta = SETTINGS_META.get(key)
    if not meta:
        await cb.answer(); return
    label, _, hint = meta
    s = await storage.get_settings()
    await state.clear()
    await state.set_state(EditSetting.waiting)
    await state.update_data(key=key)
    _clear_screen(cb.from_user.id)   # FSM prompt — don't track
    await _cb_edit(cb,
        f"⚙️ <b>{label}</b>\nСейчас: <code>{s.get(key, '—')}</code>\n\n{hint}",
        kb_cancel("menu:settings"))
    await cb.answer()


@router.message(EditSetting.waiting)
async def set_edit(msg: Message, state: FSMContext) -> None:
    if not _ok(msg): return
    data = await state.get_data()
    key = data.get("key", "")
    meta = SETTINGS_META.get(key)
    if not meta:
        await state.clear(); return
    label, typ, _ = meta
    raw = (msg.text or "").strip()
    try:
        v = typ(raw)
    except (ValueError, TypeError):
        await msg.answer(f"❌ Не число: <code>{raw}</code>"); return
    # Per-key clamping
    if key == "update_interval":
        if v < 2:        v = typ(2)
        if v > 86400:    v = typ(86400)
    elif key == "concurrency":
        if v < 1:        v = typ(1)
        if v > 10:       v = typ(10)
    elif key == "max_attempts":
        if v < 0:        v = typ(0)
    elif v <= 0:
        await msg.answer("❌ Введите положительное число"); return
    await storage.update_setting(key, v)
    await state.clear()
    s = await storage.get_settings()
    disp = "∞" if (key == "max_attempts" and v == 0) else str(v)
    sent = await msg.answer(
        f"✅ {label} → <code>{disp}</code>",
        reply_markup=kb_settings(s))
    _set_screen(msg.from_user.id, "settings", "",
                sent.chat.id, sent.message_id)


# ───────────────────────── Add account ─────────────────────────

@router.callback_query(F.data == "acc:add")
async def cb_add(cb: CallbackQuery, state: FSMContext) -> None:
    if not _ok(cb): return
    await state.clear()
    await state.set_state(AddAcc.name)
    _clear_screen(cb.from_user.id)
    await _cb_edit(cb,
        f"➕ <b>Новый аккаунт</b>\n{_HR}\nШаг <b>1/4</b> — Имя\n\n"
        "Введите название аккаунта:",
        kb_cancel())
    await cb.answer()


@router.message(AddAcc.name)
async def add_name(msg: Message, state: FSMContext) -> None:
    if not _ok(msg): return
    name = (msg.text or "").strip()
    if not name:
        await msg.answer("❌ Пустое имя"); return
    if any(a["name"] == name for a in await storage.get_accounts()):
        await msg.answer(f"❌ <code>{name}</code> уже есть"); return
    await state.update_data(name=name)
    await state.set_state(AddAcc.auth_type)
    await msg.answer(
        f"✅ Имя: <b>{name}</b>\n\nШаг <b>2/4</b> — Тип авторизации",
        reply_markup=kb_auth_type())


@router.callback_query(F.data.startswith("auth:"))
async def cb_auth(cb: CallbackQuery, state: FSMContext) -> None:
    if not _ok(cb): return
    if await state.get_state() != AddAcc.auth_type.state:
        await cb.answer(); return
    atype = cb.data.split(":", 1)[1]
    if atype not in ("oauth", "iam"):
        await cb.answer(); return
    await state.update_data(auth_type=atype)
    await state.set_state(AddAcc.token)
    if atype == "iam":
        hint = ("✅ Тип: <b>IAM</b>\n\nШаг <b>3/4</b> — IAM токен\n\n"
                "Введите свежий IAM токен:\n"
                "<i>yc iam create-token</i>\n"
                "Срок жизни ~12ч.")
    else:
        hint = ("✅ Тип: <b>OAuth</b>\n\nШаг <b>3/4</b> — OAuth токен\n\n"
                "Введите OAuth токен Yandex Cloud:\n"
                "<i>cloud.yandex.com → Профиль → OAuth</i>")
    await _cb_edit(cb, hint, kb_cancel())
    await cb.answer()


@router.message(AddAcc.token)
async def add_token(msg: Message, state: FSMContext) -> None:
    if not _ok(msg): return
    t = (msg.text or "").strip()
    if not t:
        await msg.answer("❌ Пустой токен"); return
    await state.update_data(oauth_token=t, zones=[])
    await state.set_state(AddAcc.zone)
    await msg.answer(
        "✅ Токен сохранён\n\nШаг <b>4/4</b> — Зоны (одна или несколько)\n\n"
        "<i>Отметьте чек-боксами, нажмите «Готово».\n"
        "Folder и billing определятся автоматически при первом запуске.</i>",
        reply_markup=kb_zones_multi("addzone", []))


@router.callback_query(F.data.startswith("addzone:"))
async def cb_addzone(cb: CallbackQuery, state: FSMContext) -> None:
    if not _ok(cb): return
    if await state.get_state() != AddAcc.zone.state:
        await cb.answer(); return
    parts = cb.data.split(":")
    action = parts[1] if len(parts) > 1 else ""
    data = await state.get_data()
    selected = list(data.get("zones", []))

    if action == "toggle" and len(parts) == 3:
        zone = parts[2]
        if zone in selected:
            selected.remove(zone)
        else:
            selected.append(zone)
        await state.update_data(zones=selected)
        await _cb_edit(cb,
            "✅ Токен сохранён\n\nШаг <b>4/4</b> — Зоны (одна или несколько)\n\n"
            "<i>Отметьте чек-боксами, нажмите «Готово».</i>",
            kb_zones_multi("addzone", selected))
        await cb.answer()
        return

    if action == "done":
        if not selected:
            await cb.answer("Выберите хотя бы одну зону", show_alert=True)
            return
        await state.set_state(AddAcc.target_ip)
        z_disp = ", ".join(selected)
        await _cb_edit(cb,
            f"✅ Зоны: <code>{z_disp}</code>\n\n"
            f"Последний шаг — Цель\n\n{IP_HINT}",
            kb_cancel())
        await cb.answer()
        return
    await cb.answer()


@router.message(AddAcc.target_ip)
async def add_ip(msg: Message, state: FSMContext) -> None:
    if not _ok(msg): return
    ip = (msg.text or "").strip()
    if not _valid_ip(ip):
        await msg.answer(f"❌ Неверный формат.\n\n{IP_HINT}"); return
    data = await state.get_data()
    for k in ("name", "auth_type", "oauth_token", "zones"):
        if k not in data:
            await msg.answer("❌ Данные утеряны, начните заново (/start)")
            await state.clear()
            return
    acc = {**data, "target_ip": ip}
    acc.pop("zone", None)   # legacy field cleanup
    await storage.upsert_account(acc)
    await state.clear()
    accs = await storage.get_accounts()
    z_disp = ", ".join(acc["zones"])
    sent = await msg.answer(
        f"✅ <b>Аккаунт добавлен</b>\n{_HR}\n"
        f"📛 <b>{acc['name']}</b>\n📍 <code>{z_disp}</code>\n"
        f"🎯 <code>{ip}</code>",
        reply_markup=kb_accounts(accs))
    _set_screen(msg.from_user.id, "list", "",
                sent.chat.id, sent.message_id)


# ───────────────────────── Account view / edit ─────────────────────────

@router.callback_query(F.data.startswith("acc:view:"))
async def cb_acc_view(cb: CallbackQuery, state: FSMContext) -> None:
    if not _ok(cb): return
    await state.clear()
    name = cb.data.split(":", 2)[2]
    acc = await storage.get_account(name)
    if not acc:
        await cb.answer("Не найден", show_alert=True); return
    s = await storage.get_settings()
    h = _hunters.get(name)
    running = bool(h and h.running)
    found   = bool(h and h.status.state == HState.FOUND)
    await _cb_edit(cb, txt_acc(acc, s["show_errors"], s),
                   kb_acc_view(name, running, found))
    _set_screen(cb.from_user.id, "acc", name,
                cb.message.chat.id, cb.message.message_id)
    await cb.answer()


# ── Start / stop ──

@router.callback_query(F.data.startswith("acc:start:"))
async def cb_start_hunt(cb: CallbackQuery) -> None:
    if not _ok(cb): return
    name = cb.data.split(":", 2)[2]
    h = await _get_or_create_hunter(name)
    if not h:
        await cb.answer("Нет аккаунта", show_alert=True); return
    if h.running:
        await cb.answer("Уже запущено"); return
    await h.start()
    await cb.answer("▶️ Запущено")
    acc = await storage.get_account(name)
    s = await storage.get_settings()
    if acc:
        await _cb_edit(cb, txt_acc(acc, s["show_errors"], s),
                       kb_acc_view(name, True, False))
        _set_screen(cb.from_user.id, "acc", name,
                    cb.message.chat.id, cb.message.message_id)


@router.callback_query(F.data.startswith("acc:stop:"))
async def cb_stop_hunt(cb: CallbackQuery) -> None:
    if not _ok(cb): return
    name = cb.data.split(":", 2)[2]
    h = _hunters.get(name)
    if h and h.running:
        await cb.answer("⏳ Останавливаю…")
        await h.stop()
    else:
        await cb.answer("Не запущено")
    acc = await storage.get_account(name)
    s   = await storage.get_settings()
    if acc:
        running = bool(h and h.running)
        found   = bool(h and h.status.state == HState.FOUND)
        await _cb_edit(cb, txt_acc(acc, s["show_errors"], s),
                       kb_acc_view(name, running, found))
        _set_screen(cb.from_user.id, "acc", name,
                    cb.message.chat.id, cb.message.message_id)


# ── Edit ──

_EDIT_LABELS = {
    "name":                "Имя",
    "oauth_token":         "Токен",
    "folder_id":           "Folder ID",
    "zone":                "Зону",
    "target_ip":           "Цель",
    "organization_id":     "Organization ID",
    "billing_account_id":  "Billing Account ID",
}


@router.callback_query(F.data.startswith("acc:edit:"))
async def cb_acc_edit(cb: CallbackQuery, state: FSMContext) -> None:
    if not _ok(cb): return
    _, _, name, field = cb.data.split(":", 3)
    acc = await storage.get_account(name)
    if not acc:
        await cb.answer("Нет", show_alert=True); return
    h = _hunters.get(name)
    if h and h.running:
        await cb.answer("Сначала остановите охоту", show_alert=True); return

    await state.clear()
    _clear_screen(cb.from_user.id)
    if field == "zone":
        cur = _zones_of(acc)
        await state.set_state(EditZones.selecting)
        await state.update_data(name=name, zones=cur)
        await _cb_edit(cb,
            f"📍 <b>Зоны</b>\nТекущие: <code>{', '.join(cur) or '—'}</code>\n\n"
            "<i>Отметьте чек-боксами, нажмите «Готово».</i>",
            kb_zones_multi(f"setzone:{name}", cur,
                           cancel_to=f"acc:view:{name}"))
        await cb.answer(); return

    await state.set_state(EditField.waiting)
    await state.update_data(name=name, field=field)
    cur = acc.get(field, "")
    disp = _mask(cur) if field == "oauth_token" else (cur or "<i>авто</i>")
    if field == "target_ip":
        extra = f"\n\n{IP_HINT}"
    elif field in ("organization_id", "billing_account_id", "folder_id"):
        hints = {
            "organization_id":    "console.cloud.yandex.ru → Организация → ID",
            "billing_account_id": "console.cloud.yandex.ru → Биллинг → ID",
            "folder_id":          "console.cloud.yandex.ru → каталог → ID",
        }
        extra = ("\n\nВведите ID или <code>-</code> для автоопределения.\n"
                 f"<i>Где взять:</i> {hints[field]}")
    else:
        extra = "\n\nВведите новое значение:"
    await _cb_edit(cb,
        f"✏️ <b>{_EDIT_LABELS.get(field, field)}</b>\n"
        f"Сейчас: <code>{disp}</code>{extra}",
        kb_cancel(f"acc:view:{name}"))
    await cb.answer()


@router.callback_query(F.data.startswith("setzone:"))
async def cb_setzone(cb: CallbackQuery, state: FSMContext) -> None:
    if not _ok(cb): return
    if await state.get_state() != EditZones.selecting.state:
        await cb.answer(); return
    parts = cb.data.split(":")
    # setzone:<name>:toggle:<zone>  |  setzone:<name>:done
    if len(parts) < 3:
        await cb.answer(); return
    name   = parts[1]
    action = parts[2]
    data = await state.get_data()
    selected = list(data.get("zones", []))

    if action == "toggle" and len(parts) == 4:
        zone = parts[3]
        if zone in selected:
            selected.remove(zone)
        else:
            selected.append(zone)
        await state.update_data(zones=selected)
        await _cb_edit(cb,
            f"📍 <b>Зоны</b>\n\n<i>Отметьте чек-боксами, нажмите «Готово».</i>",
            kb_zones_multi(f"setzone:{name}", selected,
                           cancel_to=f"acc:view:{name}"))
        await cb.answer()
        return

    if action == "done":
        if not selected:
            await cb.answer("Выберите хотя бы одну зону", show_alert=True)
            return
        acc = await storage.get_account(name)
        if not acc:
            await state.clear()
            await cb.answer("Нет", show_alert=True); return
        acc["zones"] = selected
        acc.pop("zone", None)
        await storage.upsert_account(acc)
        # Refresh hunter's zones if it exists
        h = _hunters.get(name)
        if h:
            h._zones = list(selected)
        await state.clear()
        s = await storage.get_settings()
        await _cb_edit(cb, txt_acc(acc, s["show_errors"], s),
                       kb_acc_view(name, False, False))
        _set_screen(cb.from_user.id, "acc", name,
                    cb.message.chat.id, cb.message.message_id)
        await cb.answer(f"✅ {len(selected)} зон")
        return
    await cb.answer()


@router.message(EditField.waiting)
async def edit_val(msg: Message, state: FSMContext) -> None:
    if not _ok(msg): return
    data = await state.get_data()
    name  = data.get("name", "")
    field = data.get("field", "")
    val   = (msg.text or "").strip()

    optional = ("organization_id", "billing_account_id", "folder_id")
    if field in optional and val == "-":
        val = ""
    if not val and field not in optional:
        await msg.answer("❌ Пусто"); return
    if field == "target_ip" and not _valid_ip(val):
        await msg.answer(f"❌ Формат.\n\n{IP_HINT}"); return
    acc = await storage.get_account(name)
    if not acc:
        await state.clear()
        await msg.answer("❌ Нет аккаунта"); return

    if field == "name" and val != name:
        if any(a["name"] == val for a in await storage.get_accounts()):
            await msg.answer(f"❌ <code>{val}</code> уже есть"); return
        acc["name"] = val
        await storage.rename_account(name, acc)
        if name in _hunters:
            _hunters[val] = _hunters.pop(name)
        name = val
    elif field in optional and not val:
        acc.pop(field, None)
        await storage.upsert_account(acc)
    else:
        acc[field] = val
        await storage.upsert_account(acc)

    await state.clear()
    s = await storage.get_settings()
    sent = await msg.answer(txt_acc(acc, s["show_errors"], s),
                            reply_markup=kb_acc_view(name, False, False))
    _set_screen(msg.from_user.id, "acc", name,
                sent.chat.id, sent.message_id)


# ── Delete ──

@router.callback_query(F.data.startswith("acc:del:"))
async def cb_acc_del(cb: CallbackQuery) -> None:
    if not _ok(cb): return
    parts = cb.data.split(":")
    name = parts[2]
    confirmed = len(parts) == 4 and parts[3] == "yes"
    acc = await storage.get_account(name)
    if not acc:
        await cb.answer("Нет", show_alert=True); return

    if confirmed:
        h = _hunters.pop(name, None)
        if h and h.running:
            await h.stop()
        await storage.delete_account(name)
        accs = await storage.get_accounts()
        await _cb_edit(cb, txt_accs(accs), kb_accounts(accs))
        _set_screen(cb.from_user.id, "list", "",
                    cb.message.chat.id, cb.message.message_id)
        await cb.answer("🗑 Удалено"); return

    h = _hunters.get(name)
    if h and h.running:
        await cb.answer("Сначала остановите охоту", show_alert=True); return
    await _cb_edit(cb,
        f"🗑 Удалить <b>{name}</b>?\n\n<i>Облака на YC не трогаем.</i>",
        kb_confirm_del(name))
    _clear_screen(cb.from_user.id)   # confirmation prompt — transient
    await cb.answer()


# ───────────────────────── Found notification ─────────────────────────

async def _notify_error(name: str, st: HunterStatus) -> None:
    if _bot_ref is None:
        return
    text = (
        f"❌ <b>ОШИБКА</b>\n{_HR}\n"
        f"👤 <b>{name}</b>\n"
        f"⚠️ <code>{(st.last_error or 'Без описания')[:300]}</code>\n"
        f"🔄 {_num(st.attempts)} попыток"
    )
    for admin in _ADMINS:
        try:
            await _bot_ref.send_message(admin, text,
                                        link_preview_options=_NO_PREVIEW)
        except Exception as e:
            print(f"[bot] notify-err {admin}: {e}")


async def _notify_found(name: str, st: HunterStatus) -> None:
    s = await storage.get_settings()
    if not s.get("notify_found", True) or _bot_ref is None:
        return
    text = (
        f"🎉 <b>IP НАЙДЕН!</b>\n{_HR}\n"
        f"👤 <b>{name}</b>\n"
        f"🌐 <code>{st.found_ip}</code>\n"
        f"🔒 <code>{st.found_address_id}</code>\n"
        f"☁️ <code>{st.found_cloud_id}</code>\n"
        f"📁 <code>{st.found_folder_id}</code>\n"
        f"🔄 {_num(st.attempts)} попыток · ☁️×{st.clouds_rotated}"
    )
    for admin in _ADMINS:
        try:
            await _bot_ref.send_message(admin, text,
                                        link_preview_options=_NO_PREVIEW)
        except Exception as e:
            print(f"[bot] notify {admin}: {e}")


# ───────────────────────── Supervisor ─────────────────────────

async def _supervisor() -> None:
    """Lightweight watcher (every 30s):
    - auto-stop hunters that hit max_attempts
    - send notify_errors on transition into ERROR state
    Doesn't touch YC API — only reads in-memory hunter status.
    """
    while True:
        try:
            await asyncio.sleep(30.0)
            s = await storage.get_settings()
            cap = int(s.get("max_attempts", 0) or 0)
            notify = bool(s.get("notify_errors", False))

            for name, h in list(_hunters.items()):
                st = h.status
                # Auto-stop on max_attempts
                if cap > 0 and h.running and st.attempts >= cap \
                   and st.state not in (HState.FOUND,):
                    st.last_error = (f"🛑 Лимит {cap} попыток достигнут — "
                                     "охота остановлена.")
                    asyncio.create_task(h.stop())
                # Edge-trigger error notification
                prev = _last_seen_state.get(name)
                if prev != st.state:
                    _last_seen_state[name] = st.state
                    if notify and st.state == HState.ERROR \
                       and prev not in (None, HState.ERROR):
                        asyncio.create_task(_notify_error(name, st))
        except asyncio.CancelledError:
            return
        except Exception as e:
            print(f"[bot] supervisor: {e}")


# ───────────────────────── Live updater ─────────────────────────

async def _live_updater() -> None:
    """Refresh ONLY the screen each user is currently on.

    By tracking a single 'current screen' per user we never overwrite
    a sub-screen (FSM prompt, edit form, settings page) the user has
    navigated to.  The user can move freely through the bot while the
    hunt runs in the background.
    """
    if _bot_ref is None:
        return
    last_render: dict[tuple[int, int], int] = {}   # (chat,msg) -> hash
    while True:
        try:
            s = await storage.get_settings()
            interval = max(2.0, float(s.get("update_interval", 3.0)))
            show_errors = bool(s.get("show_errors", False))

            # Only re-render if some hunter actually advanced
            tick = max((h.status.last_update for h in _hunters.values()),
                       default=0.0)

            edits: list = []
            accs_cache: Optional[list[dict]] = None

            async def _accs() -> list[dict]:
                nonlocal accs_cache
                if accs_cache is None:
                    accs_cache = await storage.get_accounts()
                return accs_cache

            for uid, scr in list(_screens.items()):
                key = (scr.chat_id, scr.msg_id)
                if scr.kind == "main":
                    accs = await _accs()
                    text = txt_main(accs, show_errors)
                    kb   = _kb_main_for(accs)
                elif scr.kind == "list":
                    accs = await _accs()
                    text = txt_accs(accs)
                    kb   = kb_accounts(accs)
                elif scr.kind == "acc":
                    accs = await _accs()
                    acc = next((a for a in accs if a["name"] == scr.ref), None)
                    if not acc:
                        _clear_screen(uid); continue
                    h = _hunters.get(scr.ref)
                    text = txt_acc(acc, show_errors, s)
                    kb   = kb_acc_view(scr.ref,
                                       bool(h and h.running),
                                       bool(h and h.status.state == HState.FOUND))
                else:
                    continue   # settings/transient — skip live refresh

                # Skip if nothing changed (cheap content hash)
                h_text = hash(text)
                if last_render.get(key) == h_text:
                    continue
                # For main/list: only update when there's hunt activity
                if scr.kind in ("main", "list") and tick == 0.0 \
                   and last_render.get(key) is not None:
                    continue
                last_render[key] = h_text
                edits.append(_safe_edit(_bot_ref, scr.chat_id, scr.msg_id,
                                        text, kb))

            if edits:
                await asyncio.gather(*edits, return_exceptions=True)

            await asyncio.sleep(interval)
        except asyncio.CancelledError:
            return
        except Exception as e:
            print(f"[bot] live updater: {e}")
            await asyncio.sleep(3.0)


# ───────────────────────── Build ─────────────────────────

async def _shutdown() -> None:
    tasks = [h.stop() for h in _hunters.values() if h.running]
    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)


def build(token: str, admin_ids: set[int]) -> tuple[Bot, Dispatcher]:
    global _ADMINS
    _ADMINS = set(admin_ids)

    bot = Bot(token=token,
              default=DefaultBotProperties(parse_mode=ParseMode.HTML))
    dp  = Dispatcher(storage=MemoryStorage())
    dp.include_router(router)

    async def _on_startup() -> None:
        global _bot_ref, _updater_task, _supervisor_task
        _bot_ref = bot
        _updater_task    = asyncio.create_task(_live_updater())
        _supervisor_task = asyncio.create_task(_supervisor())
        print(f"[bot] started. Admins: {sorted(admin_ids)}")

    async def _on_shutdown() -> None:
        for t in (_updater_task, _supervisor_task):
            if t:
                t.cancel()
        await _shutdown()

    dp.startup.register(_on_startup)
    dp.shutdown.register(_on_shutdown)
    return bot, dp
