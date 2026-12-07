"""对端同步客户端：内部 HTTP，断链（开关断开或网络不可达）时统一抛 SyncUnavailable。"""
from __future__ import annotations

import httpx


class SyncUnavailable(RuntimeError):
    pass


class SyncClient:
    def __init__(self, peer_api: str, timeout: float = 2.0):
        self._base = peer_api.rstrip("/")
        self._timeout = timeout

    def _post(self, path: str, payload: dict) -> dict:
        try:
            resp = httpx.post(f"{self._base}{path}", json=payload, timeout=self._timeout)
        except httpx.HTTPError as exc:
            raise SyncUnavailable(f"对端不可达: {exc}") from exc
        if resp.status_code == 503:
            raise SyncUnavailable("对端同步开关处于断开状态")
        if resp.status_code >= 400:
            raise SyncUnavailable(f"对端返回 {resp.status_code}: {resp.text[:120]}")
        return resp.json()

    def borrow(self, *, server_id: str, wanted_ip: str | None = None) -> dict:
        return self._post("/internal/borrow", {"server_id": server_id, "wanted_ip": wanted_ip})

    def return_address(self, *, ip: str, server_id: str) -> dict:
        return self._post("/internal/return", {"ip": ip, "server_id": server_id})

    def reconcile(self, *, server_id: str, leases: list[dict], addresses: list[dict],
                  tombstones: list[dict] | None = None) -> dict:
        return self._post(
            "/internal/reconcile",
            {"server_id": server_id, "leases": leases, "addresses": addresses,
             "tombstones": tombstones or []},
        )
