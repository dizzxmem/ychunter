"""Async Yandex Cloud API client.

Handles:
  - OAuth/IAM auth (token cached ~12h)
  - VPC: create/delete/protect static IPs
  - Resource Manager: create/delete folders & clouds
  - Billing: bind cloud → billing account (right after cloud create)

YCQuotaError signals the hunter to rotate folder/cloud.
"""
from __future__ import annotations

import asyncio
import time
import uuid
import urllib.parse
from datetime import datetime, timezone
from typing import Optional

import aiohttp

_IAM_URL = "https://iam.api.cloud.yandex.net/iam/v1/tokens"
_VPC     = "https://vpc.api.cloud.yandex.net/vpc/v1"
_OPS     = "https://operation.api.cloud.yandex.net/operations"
_RM      = "https://resource-manager.api.cloud.yandex.net/resource-manager/v1"
_ORG     = "https://organization-manager.api.cloud.yandex.net/organization-manager/v1"
_BILL    = "https://billing.api.cloud.yandex.net/billing/v1"

_QUOTA_MARKERS = ("quota", "limit", "exceeded", "reached", "too many")


class YCError(Exception):
    pass


class YCQuotaError(YCError):
    """Quota / limit exceeded — signal for the hunter to rotate folder."""


class YCRateLimit(Exception):
    def __init__(self, retry_after: float = 2.0):
        self.retry_after = retry_after


def _is_quota_msg(msg: str) -> bool:
    low = (msg or "").lower()
    return any(k in low for k in _QUOTA_MARKERS)


class YCClient:
    def __init__(
        self,
        token: str,
        folder_id: str,
        *,
        auth_type: str = "oauth",   # "oauth" | "iam"
    ):
        self._token      = token
        self.folder_id   = folder_id
        self._auth_type  = auth_type
        self._iam: Optional[str] = None
        self._iam_exp:   float = 0.0
        if auth_type == "iam" and token:
            self._iam = token
            self._iam_exp = time.time() + 11 * 3600

        self._session: Optional[aiohttp.ClientSession] = None
        self._iam_lock  = asyncio.Lock()
        self._sess_lock = asyncio.Lock()

    # ── Session & auth ──────────────────────────────────────

    async def _sess(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            async with self._sess_lock:
                if self._session is None or self._session.closed:
                    self._session = aiohttp.ClientSession(
                        connector=aiohttp.TCPConnector(
                            limit=100, limit_per_host=50,
                            keepalive_timeout=60,
                            enable_cleanup_closed=True,
                        ),
                        timeout=aiohttp.ClientTimeout(total=20, connect=5),
                    )
        return self._session

    async def close(self) -> None:
        if self._session and not self._session.closed:
            await self._session.close()
            self._session = None

    async def _iam_token(self) -> str:
        if self._iam and time.time() < self._iam_exp - 300:
            return self._iam
        if self._auth_type == "iam":
            if self._iam:
                return self._iam
            raise YCError("IAM токен отсутствует")
        async with self._iam_lock:
            if self._iam and time.time() < self._iam_exp - 300:
                return self._iam
            sess = await self._sess()
            async with sess.post(
                _IAM_URL,
                json={"yandexPassportOauthToken": self._token},
                timeout=aiohttp.ClientTimeout(total=15),
            ) as r:
                if r.status != 200:
                    raise YCError(f"IAM {r.status}: {(await r.text())[:200]}")
                data = await r.json()
            self._iam = data["iamToken"]
            self._iam_exp = time.time() + 11 * 3600
            return self._iam

    async def _headers(self) -> dict:
        return {
            "Authorization": f"Bearer {await self._iam_token()}",
            "Content-Type":  "application/json",
        }

    # ── HTTP wrapper ────────────────────────────────────────

    async def _req(self, method: str, url: str,
                   body: dict | None = None) -> dict:
        for attempt in range(2):
            try:
                sess = await self._sess()
                async with sess.request(method, url, json=body,
                                        headers=await self._headers()) as r:
                    if r.status == 429:
                        raw = await r.text()
                        if _is_quota_msg(raw):
                            raise YCQuotaError(raw[:200])
                        raise YCRateLimit(
                            float(r.headers.get("Retry-After", "2")))
                    if r.status == 204:
                        return {}
                    try:
                        data = await r.json()
                    except Exception:
                        data = {}
                    if r.status >= 400:
                        msg = str(data.get("message", data))[:250]
                        if _is_quota_msg(msg):
                            raise YCQuotaError(msg)
                        raise YCError(f"HTTP {r.status}: {msg}")
                    return data or {}
            except (YCError, YCRateLimit):
                raise
            except (aiohttp.ClientError, asyncio.TimeoutError) as e:
                if attempt == 0:
                    await asyncio.sleep(0.3)
                    continue
                raise YCError(f"Сеть: {e}")
        return {}

    # ── Operation polling ───────────────────────────────────

    async def _poll(self, op_id: str, *, timeout: float = 30.0) -> dict:
        start = time.monotonic()
        delay = 0.0
        first = True
        while time.monotonic() - start < timeout:
            if delay > 0:
                await asyncio.sleep(delay)
            op = await self._req("GET", f"{_OPS}/{op_id}")
            if op.get("done"):
                if "error" in op:
                    err = op["error"].get("message", str(op["error"]))
                    if _is_quota_msg(err):
                        raise YCQuotaError(err)
                    raise YCError(err)
                return op
            if first:
                delay = 0.04
                first = False
            else:
                delay = min(delay * 1.5, 1.0)
        raise YCError(f"Operation {op_id} timeout")

    @staticmethod
    def _op_error(op: dict) -> None:
        if "error" in op:
            err = op["error"].get("message", str(op["error"]))
            if _is_quota_msg(err):
                raise YCQuotaError(err)
            raise YCError(err)

    # ── VPC: addresses ──────────────────────────────────────

    async def create_address(self, zone: str) -> tuple[str, str]:
        """Create static IP in current folder.  Returns (id, address)."""
        op = await self._req("POST", f"{_VPC}/addresses", {
            "folderId": self.folder_id,
            "name":     f"h-{uuid.uuid4().hex[:10]}",
            "externalIpv4AddressSpec": {"zoneId": zone},
        })
        if op.get("done"):
            self._op_error(op)
            resp = op.get("response", {})
        else:
            resp = (await self._poll(op["id"], timeout=20.0)).get("response", {})
        return resp["id"], resp["externalIpv4Address"]["address"]

    async def delete_address(self, address_id: str) -> None:
        if not address_id:
            return
        try:
            op = await self._req("DELETE", f"{_VPC}/addresses/{address_id}")
            if isinstance(op, dict) and op.get("id") and not op.get("done"):
                try:
                    await self._poll(op["id"], timeout=15.0)
                except YCError:
                    pass
        except YCError as e:
            if "404" in str(e):
                return
            raise

    async def protect_address(self, address_id: str) -> None:
        await self._req("PATCH", f"{_VPC}/addresses/{address_id}", {
            "updateMask":         "deletionProtection",
            "deletionProtection": True,
        })

    # ── Resource Manager: folders ──────────────────────────

    async def get_cloud_id(self) -> str:
        d = await self._req("GET", f"{_RM}/folders/{self.folder_id}")
        cid = d.get("cloudId", "")
        if not cid:
            raise YCError("cloudId не получен для folder'а")
        return cid

    async def create_folder(self, cloud_id: str) -> str:
        op = await self._req("POST", f"{_RM}/folders", {
            "cloudId":     cloud_id,
            "name":        f"h-{uuid.uuid4().hex[:10]}",
            "description": "auto by ip-hunter",
        })
        if op.get("done"):
            self._op_error(op)
            return op["response"]["id"]
        done = await self._poll(op["id"], timeout=60.0)
        return done["response"]["id"]

    async def list_cloud_folders(self, cloud_id: str) -> list[dict]:
        out: list[dict] = []
        token = ""
        for _ in range(20):
            url = f"{_RM}/folders?cloudId={cloud_id}&pageSize=100"
            if token:
                url += f"&pageToken={urllib.parse.quote(token)}"
            d = await self._req("GET", url)
            for f in d.get("folders", []):
                out.append({
                    "id":     f["id"],
                    "name":   f.get("name", ""),
                    "status": f.get("status", ""),
                })
            token = d.get("nextPageToken", "")
            if not token:
                break
        return out

    def set_folder(self, folder_id: str) -> None:
        self.folder_id = folder_id

    # ── Organizations & Billing ─────────────────────────────

    async def auto_organization_id(self) -> str:
        d = await self._req("GET", f"{_ORG}/organizations")
        orgs = d.get("organizations", [])
        if not orgs:
            raise YCError("Нет доступных организаций")
        return orgs[0]["id"]

    async def list_all_organizations(self) -> list[dict]:
        """All orgs the token can see."""
        d = await self._req("GET", f"{_ORG}/organizations")
        return [{"id": o["id"], "name": o.get("name", "")}
                for o in d.get("organizations", [])]

    async def find_first_active_cloud(self) -> tuple[str, str]:
        """Scan ALL accessible orgs and return (org_id, cloud_id) of
        the first usable cloud.  YC's list endpoint omits Cloud.status
        in REST so we treat any returned cloud as usable (excluding
        explicitly-deleting ones)."""
        try:
            orgs = await self.list_all_organizations()
        except Exception as e:
            raise YCError(f"orgs list: {e}")
        if not orgs:
            raise YCError("Токену не доступна ни одна организация")
        for org in orgs:
            try:
                clouds = await self.list_clouds(org["id"])
            except Exception:
                continue
            for c in clouds:
                st = (c.get("status") or "").upper()
                if st in ("DELETING", "PENDING_DELETION"):
                    continue
                return org["id"], c["id"]
        raise YCError(
            f"В {len(orgs)} организациях нет доступных облаков "
            "(или у токена нет прав resource-manager.clouds.list)."
        )

    async def list_billing_accounts(self) -> list[dict]:
        d = await self._req("GET", f"{_BILL}/billingAccounts")
        return [{"id": b["id"], "name": b.get("name", ""),
                 "active": b.get("active", False)}
                for b in d.get("billingAccounts", [])]

    async def auto_billing_id(self) -> str:
        accs = await self.list_billing_accounts()
        active = [a for a in accs if a.get("active")]
        pool = active or accs
        if not pool:
            raise YCError("Нет доступных billing-аккаунтов")
        return pool[0]["id"]

    # ── Clouds ───────────────────────────────────────────────

    async def create_cloud_with_billing(
        self, organization_id: str, billing_id: str,
    ) -> str:
        """Create a new cloud AND bind it to billing in one go.

        Steps:
          1) POST /clouds (billingAccountId may be honoured by YC)
          2) POST :bindBillableObject — guarantees binding (with retries)
          3) Verify binding actually applied — if not, delete the orphan

        Returns cloud_id only after billing is REALLY bound.
        Raises YCQuotaError on cloud limit.
        Raises YCError after deleting the orphan when bind cannot succeed.
        """
        body = {
            "organizationId":   organization_id,
            "name":             f"h-{uuid.uuid4().hex[:10]}",
            "description":      "auto by ip-hunter",
            "billingAccountId": billing_id,
        }
        op = await self._req("POST", f"{_RM}/clouds", body)
        if op.get("done"):
            self._op_error(op)
            cloud_id = op["response"]["id"]
        else:
            done = await self._poll(op["id"], timeout=120.0)
            cloud_id = done["response"]["id"]

        # Bind with retries — bindBillableObject is async (Operation).
        bind_err: Optional[Exception] = None
        for attempt in range(3):
            try:
                await self.bind_billing(billing_id, cloud_id)
                bind_err = None
                break
            except YCError as e:
                msg = str(e).lower()
                if "already" in msg:
                    bind_err = None
                    break
                bind_err = e
                if attempt < 2:
                    await asyncio.sleep(1.5)

        # If bind never succeeded — verify (maybe POST 'failed' but it's
        # actually bound), and only then give up + delete orphan.
        if bind_err is not None:
            try:
                bound = await self.resolve_billing_for_cloud(cloud_id)
            except Exception:
                bound = ""
            if bound == billing_id:
                return cloud_id
            try:
                await self.delete_cloud(cloud_id)
            except Exception:
                pass
            raise YCError(
                f"Не удалось привязать billing к cloud {cloud_id}: "
                f"{str(bind_err)[:140]}"
            )
        return cloud_id

    async def delete_cloud(self, cloud_id: str) -> None:
        """Delete cloud IMMEDIATELY (deleteAfter=now), bypassing the
        default 7-day pending-deletion window so quota frees up fast.
        """
        if not cloud_id:
            return
        # YC: deleteAfter=<RFC3339 timestamp in the past/present> → instant
        now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        url = (f"{_RM}/clouds/{cloud_id}"
               f"?deleteAfter={urllib.parse.quote(now_iso)}")
        try:
            await self._req("DELETE", url)
        except YCError as e:
            msg = str(e)
            if "404" in msg:
                return
            # Some YC frontends reject the query param — fall back to plain DELETE
            if "400" in msg or "invalid" in msg.lower():
                try:
                    await self._req("DELETE", f"{_RM}/clouds/{cloud_id}")
                    return
                except YCError as e2:
                    if "404" in str(e2):
                        return
                    raise
            raise

    async def list_clouds(self, organization_id: str) -> list[dict]:
        """List clouds in an organization."""
        out: list[dict] = []
        token = ""
        for _ in range(20):
            url = f"{_RM}/clouds?organizationId={organization_id}&pageSize=100"
            if token:
                url += f"&pageToken={urllib.parse.quote(token)}"
            d = await self._req("GET", url)
            for c in d.get("clouds", []):
                out.append({
                    "id":     c["id"],
                    "name":   c.get("name", ""),
                    "status": c.get("status", ""),
                })
            token = d.get("nextPageToken", "")
            if not token:
                break
        return out

    async def cloud_status(self, cloud_id: str) -> str:
        try:
            d = await self._req("GET", f"{_RM}/clouds/{cloud_id}")
            return d.get("status", "")
        except YCError as e:
            if "404" in str(e) or "not found" in str(e).lower():
                return ""
            raise

    async def bind_billing(self, billing_id: str, cloud_id: str) -> None:
        """Bind cloud to billing account.

        Per YC docs the REST endpoint is the SUB-RESOURCE collection:
            POST /billing/v1/billingAccounts/{id}/billableObjectBindings

        Returns an Operation — we MUST poll it; otherwise YC may not
        actually apply the binding and the cloud is left unbillable.
        """
        body = {"billableObject": {"type": "cloud", "id": cloud_id}}
        last_err: Optional[Exception] = None
        # Primary endpoint per current YC docs, plus action-style
        # fallbacks for older frontends.
        for url in (
            f"{_BILL}/billingAccounts/{billing_id}/billableObjectBindings",
            f"{_BILL}/billingAccounts/{billing_id}:bindBillableObject",
            f"{_BILL}/billingAccounts/{billing_id}/bindBillableObject",
        ):
            try:
                op = await self._req("POST", url, body)
                if isinstance(op, dict) and op.get("id") and not op.get("done"):
                    await self._poll(op["id"], timeout=60.0)
                elif isinstance(op, dict) and op.get("error"):
                    self._op_error(op)
                return
            except YCError as e:
                msg = str(e)
                if "already" in msg.lower():
                    return
                if "404" in msg:
                    last_err = e
                    continue
                raise
        if last_err:
            raise last_err

    async def resolve_billing_for_cloud(self, cloud_id: str) -> str:
        """Find which billing account a cloud is currently bound to.
        Returns "" if not bound."""
        try:
            accs = await self.list_billing_accounts()
        except Exception:
            return ""
        for ba in accs:
            try:
                d = await self._req("GET",
                    f"{_BILL}/billingAccounts/{ba['id']}/billableObjectBindings"
                    f"?pageSize=1000")
            except Exception:
                continue
            for binding in d.get("billableObjectBindings", []):
                obj = binding.get("billableObject") or {}
                if obj.get("id") == cloud_id and obj.get("type") == "cloud":
                    return ba["id"]
        return ""

    async def first_folder_in_cloud(self, cloud_id: str) -> str:
        """Return a usable folder id (YC creates 'default' on cloud setup).
        Falls back to creating one if none."""
        folders = await self.list_cloud_folders(cloud_id)
        usable = [f for f in folders if (f.get("status") or "").upper()
                  not in ("DELETING", "PENDING_DELETION")]
        if usable:
            return usable[0]["id"]
        return await self.create_folder(cloud_id)
