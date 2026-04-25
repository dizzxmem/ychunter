"""Per-account IP hunter — independent from others.

Strategy:
  1. Hunt IPs in current folder at full throughput.
  2. On quota error → create NEW CLOUD (with billing pre-attached),
     switch into it, drop the previous bot-created cloud.
  3. On cloud-quota error → enter WAITING: delete every bot-created
     cloud, poll until gone, then restart from initial folder.
  4. On target IP match → protect + notify, stop.

Required token roles:
  - resource-manager.clouds.create / delete
  - billing.accounts.editor   (cloud→billing bind)
  - vpc.admin                 (addresses)
"""
from __future__ import annotations

import asyncio
import random
import time
from dataclasses import dataclass, field
from enum import Enum
from typing import Awaitable, Callable, Optional

from .yc_client import YCClient, YCQuotaError, YCRateLimit


def _zones_of(acc: dict) -> list[str]:
    """Read zones from account.  Backward-compat: legacy 'zone' (string)."""
    z = acc.get("zones")
    if isinstance(z, list) and z:
        return [str(x) for x in z if x]
    legacy = acc.get("zone", "")
    return [legacy] if legacy else []


# ───────────────────────── IP matching ─────────────────────────

def ip_matches(ip: str, patterns: str) -> bool:
    """Match IP against any of comma-separated patterns."""
    ip = (ip or "").strip()
    if not ip:
        return False
    for raw in (patterns or "").split(","):
        p = raw.strip()
        if not p:
            continue
        if "*" in p:
            pp, ipp = p.split("."), ip.split(".")
            if len(pp) == 4 and len(ipp) == 4 and all(
                a == "*" or a == b for a, b in zip(pp, ipp)
            ):
                return True
            continue
        if len(p.split(".")) == 4:
            if ip == p:
                return True
            continue
        if ip == p or ip.startswith(p if p.endswith(".") else p + "."):
            return True
    return False


# ───────────────────────── Status ─────────────────────────

class HState(str, Enum):
    IDLE     = "idle"
    HUNTING  = "hunting"
    ROTATE   = "rotating"
    WAITING  = "waiting_cleanup"
    FOUND    = "found"
    ERROR    = "error"
    STOPPED  = "stopped"


@dataclass
class HunterStatus:
    state:            HState = HState.IDLE
    attempts:         int   = 0
    errors:           int   = 0
    last_ip:          str   = "—"
    last_error:       str   = ""
    found_ip:         str   = ""
    found_address_id: str   = ""
    found_folder_id:  str   = ""
    found_cloud_id:   str   = ""
    current_folder:   str   = ""
    current_cloud:    str   = ""
    clouds_rotated:   int   = 0
    clouds_pending:   int   = 0
    created_clouds:   list[str] = field(default_factory=list)
    start_time:       float = 0.0
    last_update:      float = field(default_factory=time.time)

    # Speed tracking (sliding ~10s window)
    _window:          list  = field(default_factory=list)   # (ts, attempts)

    def touch(self) -> None:
        self.last_update = time.time()

    def record_attempt(self) -> None:
        self.attempts += 1
        now = time.time()
        self._window.append((now, self.attempts))
        # Prune entries older than 10s
        cut = now - 10.0
        i = 0
        while i < len(self._window) and self._window[i][0] < cut:
            i += 1
        if i:
            self._window = self._window[i:]
        self.last_update = now

    @property
    def speed(self) -> float:
        """IPs per second over the last ~10s window."""
        w = self._window
        if len(w) < 2:
            return 0.0
        dt = w[-1][0] - w[0][0]
        if dt <= 0:
            return 0.0
        return (w[-1][1] - w[0][1]) / dt


OnFound = Callable[[str, HunterStatus], Awaitable[None]]


# ───────────────────────── Hunter ─────────────────────────

class Hunter:
    def __init__(self, acc: dict, on_found: OnFound,
                 concurrency: int = 2):
        self.acc         = acc
        self.on_found    = on_found
        self.concurrency = max(1, concurrency)
        self.status      = HunterStatus()
        self._task:   Optional[asyncio.Task] = None
        self._stop    = asyncio.Event()
        self._client: Optional[YCClient] = None
        self._org_id:     str = ""
        self._billing_id: str = ""
        self._initial_cloud:  str = ""
        self._initial_folder: str = (acc.get("folder_id") or "").strip()
        self._zones: list[str] = _zones_of(acc) or ["ru-central1-a"]
        self._bind_fail_streak: int = 0

    @property
    def running(self) -> bool:
        return self._task is not None and not self._task.done()

    def _make_client(self) -> YCClient:
        return YCClient(
            token=self.acc["oauth_token"],
            folder_id=self._initial_folder,
            auth_type=self.acc.get("auth_type", "oauth"),
        )

    # ── Public API ──────────────────────────────────────

    async def start(self) -> None:
        if self.running:
            return
        self._stop.clear()
        self.status = HunterStatus()
        self.status.start_time      = time.time()
        self.status.state           = HState.HUNTING
        self.status.current_folder  = self._initial_folder
        self._task = asyncio.create_task(self._run())

    async def stop(self) -> None:
        if not self.running:
            return
        self._stop.set()
        try:
            await asyncio.wait_for(self._task, timeout=60.0)  # type: ignore
        except (asyncio.TimeoutError, asyncio.CancelledError):
            if self._task and not self._task.done():
                self._task.cancel()

    # ── Startup: detect org + billing ──────────────────

    async def _detect_env(self) -> bool:
        assert self._client

        manual_org = (self.acc.get("organization_id") or "").strip()

        # ── 1) cloud + folder + org ──
        if self._initial_folder:
            # User-specified folder → derive cloud from it (most reliable)
            try:
                self._initial_cloud = await self._client.get_cloud_id()
            except Exception as e:
                self.status.last_error = (
                    f"get_cloud_id({self._initial_folder}): {str(e)[:120]}"
                )
                return False
            self._org_id = manual_org   # may be empty; only needed for new clouds
        else:
            # Auto-detect: scan ALL orgs the token can see for an ACTIVE cloud
            try:
                if manual_org:
                    clouds = await self._client.list_clouds(manual_org)
                    usable = [c for c in clouds
                              if (c.get("status") or "").upper()
                              not in ("DELETING", "PENDING_DELETION")]
                    if not usable:
                        self.status.last_error = (
                            f"В org {manual_org} нет доступных облаков. "
                            "Удалите organization_id для авто-поиска по всем."
                        )
                        return False
                    self._org_id = manual_org
                    self._initial_cloud = usable[0]["id"]
                else:
                    self._org_id, self._initial_cloud = (
                        await self._client.find_first_active_cloud())
                self._initial_folder = await self._client.first_folder_in_cloud(
                    self._initial_cloud)
                self._client.set_folder(self._initial_folder)
            except Exception as e:
                self.status.last_error = f"Auto-detect: {str(e)[:160]}"
                return False

        # If we still don't have an org (manual folder w/o manual org) — pick one
        if not self._org_id:
            try:
                self._org_id = await self._client.auto_organization_id()
            except Exception as e:
                self.status.last_error = (
                    f"Не нашли организацию для новых облаков: {str(e)[:80]}. "
                    "Укажите organization_id в настройках."
                )
                return False

        self.status.current_cloud  = self._initial_cloud
        self.status.current_folder = self._initial_folder

        # 3) billing
        self._billing_id = (self.acc.get("billing_account_id") or "").strip()
        if not self._billing_id:
            try:
                self._billing_id = await self._client.resolve_billing_for_cloud(
                    self._initial_cloud)
            except Exception:
                pass
            if not self._billing_id:
                try:
                    self._billing_id = await self._client.auto_billing_id()
                except Exception as e:
                    self.status.last_error = (
                        f"Не нашли billing-аккаунт: {str(e)[:80]}. "
                        f"Создайте billing на console.cloud.yandex.ru "
                        f"или укажите billing_account_id вручную."
                    )
                    return False
        return True

    # ── Run loop ───────────────────────────────────────

    async def _run(self) -> None:
        self._client = self._make_client()
        try:
            if not await self._detect_env():
                self.status.state = HState.ERROR
                self.status.touch()
                return

            while not self._stop.is_set():
                self.status.state          = HState.HUNTING
                self.status.current_folder = self._client.folder_id
                self.status.touch()

                await self._hunt_burst()
                if self.status.state == HState.FOUND or self._stop.is_set():
                    break

                self.status.state = HState.ROTATE
                self.status.touch()
                rotated = await self._rotate_to_new_cloud()
                if rotated:
                    continue
                await self._wait_cleanup()
        finally:
            # Preserve FOUND / ERROR — they carry meaningful info for the user
            if self.status.state not in (HState.FOUND, HState.ERROR):
                self.status.state = HState.STOPPED
            self.status.touch()
            await self._finalize_clouds()
            if self._client:
                await self._client.close()
                self._client = None

    # ── Hunt burst ─────────────────────────────────────

    async def _hunt_burst(self) -> None:
        assert self._client
        target = self.acc["target_ip"]
        zones  = self._zones

        sem = asyncio.Semaphore(self.concurrency)
        quota = asyncio.Event()
        pending: set[asyncio.Task] = set()

        async def _one() -> None:
            if self._stop.is_set() or quota.is_set():
                return
            async with sem:
                if self._stop.is_set() or quota.is_set():
                    return
                aid, ip = "", ""
                z = random.choice(zones)
                try:
                    aid, ip = await asyncio.wait_for(
                        self._client.create_address(z), timeout=20.0)
                    self.status.last_ip = ip
                    self.status.record_attempt()

                    if ip_matches(ip, target):
                        try:
                            await asyncio.wait_for(
                                self._client.protect_address(aid), timeout=10.0)
                        except Exception as e:
                            print(f"[hunter/{self.acc['name']}] protect: {e}")
                        self.status.found_ip         = ip
                        self.status.found_address_id = aid
                        self.status.found_folder_id  = self._client.folder_id
                        self.status.found_cloud_id   = self.status.current_cloud
                        self.status.state            = HState.FOUND
                        self.status.touch()
                        try:
                            await self.on_found(self.acc["name"], self.status)
                        except Exception as e:
                            print(f"[hunter/{self.acc['name']}] on_found: {e}")
                        self._stop.set()
                        return
                    asyncio.create_task(self._safe_delete(aid))
                except YCQuotaError as e:
                    if aid:
                        asyncio.create_task(self._safe_delete(aid))
                    self.status.last_error = f"Квота: {str(e)[:100]}"
                    self.status.touch()
                    quota.set()
                except YCRateLimit as e:
                    if aid:
                        asyncio.create_task(self._safe_delete(aid))
                    self.status.errors += 1
                    self.status.last_error = f"RL: ждём {e.retry_after:.1f}с"
                    self.status.touch()
                    await asyncio.sleep(min(e.retry_after, 3.0))
                except asyncio.TimeoutError:
                    if aid:
                        asyncio.create_task(self._safe_delete(aid))
                    self.status.errors += 1
                    self.status.last_error = "Таймаут create_address"
                    self.status.touch()
                except Exception as e:
                    if aid:
                        asyncio.create_task(self._safe_delete(aid))
                    self.status.errors += 1
                    self.status.last_error = str(e)[:150]
                    self.status.touch()
                    await asyncio.sleep(0.5)

        try:
            while not self._stop.is_set() and not quota.is_set():
                while (len(pending) < self.concurrency
                       and not self._stop.is_set()
                       and not quota.is_set()):
                    t = asyncio.create_task(_one())
                    pending.add(t)
                    t.add_done_callback(pending.discard)
                if pending:
                    await asyncio.wait(pending,
                                       return_when=asyncio.FIRST_COMPLETED)
        finally:
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)

    async def _safe_delete(self, aid: str) -> None:
        try:
            await self._client.delete_address(aid)   # type: ignore
        except Exception as e:
            print(f"[hunter/{self.acc['name']}] del {aid}: {e}")

    # ── Rotate: new cloud (billing pre-attached) ───────

    async def _rotate_to_new_cloud(self) -> bool:
        """Create new cloud with billing already bound, switch into it,
        drop the previous bot-created cloud asynchronously.

        Returns True on success.
        Returns False when YC says cloud quota is exceeded → WAITING.
        """
        assert self._client
        prev_cloud = (self.status.created_clouds[-1]
                      if self.status.created_clouds else "")

        # 1) Create cloud + bind billing in one operation
        try:
            cloud_id = await asyncio.wait_for(
                self._client.create_cloud_with_billing(
                    self._org_id, self._billing_id),
                timeout=120.0)
            self._bind_fail_streak = 0
        except YCQuotaError as e:
            self.status.last_error = f"Лимит облаков: {str(e)[:100]}"
            self.status.touch()
            return False
        except asyncio.TimeoutError:
            self.status.last_error = "create_cloud: таймаут"
            self.status.touch()
            await asyncio.sleep(2.0)
            return True
        except Exception as e:
            msg = str(e)
            self.status.errors += 1
            # Bind-billing failure path — orphan cloud already deleted
            # by yc_client.  Don't loop forever creating doomed clouds.
            if "привязать" in msg.lower() or "bind" in msg.lower() \
               or "billing" in msg.lower() or "permission" in msg.lower() \
               or "403" in msg:
                self._bind_fail_streak += 1
                if self._bind_fail_streak >= 2:
                    self.status.last_error = (
                        "❗ Не удаётся привязать billing к новому облаку.\n"
                        f"{msg[:140]}\n\n"
                        "ЧТО СДЕЛАТЬ:\n"
                        "1. Токен → роль billing.accounts.editor "
                        "(на нужный billing-аккаунт)\n"
                        "2. console.cloud.yandex.ru → Биллинг → "
                        "проверьте что аккаунт активен\n"
                        "3. Перепроверьте billing_id в настройках"
                    )
                    self.status.touch()
                    self._stop.set()
                    return False
                self.status.last_error = f"Bind: {msg[:120]} (попытка {self._bind_fail_streak}/2)"
            else:
                self.status.last_error = f"create_cloud: {msg[:120]}"
            self.status.touch()
            await asyncio.sleep(2.0)
            return True

        self.status.created_clouds.append(cloud_id)
        self.status.clouds_rotated += 1
        self.status.current_cloud   = cloud_id
        self.status.touch()

        # 2) Pick a folder in the new cloud
        try:
            fid = await asyncio.wait_for(
                self._client.first_folder_in_cloud(cloud_id), timeout=60.0)
        except Exception as e:
            self.status.last_error = f"Folder в новом cloud: {str(e)[:100]}"
            self.status.touch()
            try: await self._client.delete_cloud(cloud_id)
            except Exception: pass
            try: self.status.created_clouds.remove(cloud_id)
            except ValueError: pass
            await asyncio.sleep(2.0)
            return True

        self._client.set_folder(fid)
        self.status.current_folder = fid
        self.status.touch()

        # 3) Tiny propagation delay so YC links billing
        await asyncio.sleep(2.0)

        # 4) Drop previous bot-cloud asynchronously (don't accumulate)
        if prev_cloud:
            try:
                self.status.created_clouds.remove(prev_cloud)
            except ValueError:
                pass
            asyncio.create_task(self._delete_silent(prev_cloud, "rotate"))

        return True

    async def _delete_silent(self, cloud_id: str, why: str = "") -> None:
        for attempt in range(3):
            try:
                await self._client.delete_cloud(cloud_id)   # type: ignore
                return
            except Exception as e:
                msg = str(e)
                if "404" in msg:
                    return
                if attempt == 2:
                    print(f"[hunter/{self.acc['name']}] del {cloud_id} "
                          f"give up ({why}): {e}")
                    return
                await asyncio.sleep(0.5)

    # ── WAITING: delete all created clouds, poll ───────

    async def _wait_cleanup(self) -> None:
        """Hit cloud-quota → immediately delete every cloud we created
        (with deleteAfter=now), then poll until they're really gone
        before resuming hunt."""
        assert self._client
        items = list(self.status.created_clouds)
        self.status.state          = HState.WAITING
        self.status.clouds_pending = len(items)
        self.status.last_error     = (
            f"⏳ Лимит облаков — удаляем {len(items)} шт. и ждём..."
            if items else "⏳ Лимит облаков — ждём освобождения слотов..."
        )
        self.status.touch()

        await asyncio.gather(
            *(self._delete_silent(c, "wait") for c in items),
            return_exceptions=True,
        )

        # Poll fast — delete is now instant, so this should drain in seconds
        poll_iter = 0
        while not self._stop.is_set():
            still: list[str] = []
            results = await asyncio.gather(
                *(self._client.cloud_status(c) for c in items),
                return_exceptions=True)
            for cid, s in zip(items, results):
                if isinstance(s, Exception):
                    still.append(cid); continue
                if s == "":
                    continue
                still.append(cid)
                if s not in ("DELETING", "PENDING_DELETION"):
                    asyncio.create_task(self._delete_silent(cid, "rekick"))
            items = still
            self.status.clouds_pending = len(items)
            if items:
                self.status.last_error = (
                    f"⏳ Ждём удаления {len(items)} облак(а)..."
                )
            self.status.touch()
            if not items:
                break
            poll_iter += 1
            await asyncio.sleep(2.0 if poll_iter < 10 else 5.0)

        self.status.created_clouds.clear()
        self.status.clouds_pending = 0
        self.status.last_error     = ""    # cleanup succeeded
        self._client.set_folder(self._initial_folder)
        self.status.current_cloud  = self._initial_cloud
        self.status.current_folder = self._initial_folder
        self.status.touch()

    # ── On stop: drop bot-created clouds (keep one with found IP) ──

    async def _finalize_clouds(self) -> None:
        if not self._client:
            return
        keep_cloud = self.status.found_cloud_id
        targets    = [c for c in self.status.created_clouds if c != keep_cloud]
        if not targets:
            return
        await asyncio.gather(
            *(self._delete_silent(c, "final") for c in targets),
            return_exceptions=True)
