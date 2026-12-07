"""DHCP 核心状态机：领址 / 续租 / 释放 / 借址 / 重连对账。

一致性约定：
- 联通时每次写操作成功后 best-effort 推送租约/释放标记给对端；
- 断联时只发自己持有(holder=本端)的地址，同一 IP 的有效租约至多一份；
- 释放不写空日志而是落持久化 tombstone（version=租约版本+1，随 SQLite 卷保存），
  断联释放、释放端重启、释放前的旧快照晚到，都不会让旧租约复活；
- 重连对账按 (version, mac) 归并租约、tombstone 取高版本且平手算释放赢，
  split-brain 取高版本并把被裁租约转 tombstone 防止对端再推回来。
"""
from __future__ import annotations

import asyncio
import itertools
from collections import deque

from . import config
from .clock import SimClock
from .storage import LeaseStore
from .sync_client import SyncClient, SyncUnavailable

# NAK 原因码（同时给出中文说明）
REASONS = {
    "POOL_EXHAUSTED": "本端持有地址已全部分配，且同步链路断开，无法向对端借址",
    "PEER_EXHAUSTED": "本端地址用完，向对端借址失败：对端也没有空闲地址",
    "NOT_HOLDER": "该地址不由本端持有，且同步链路断开，无法处理",
    "NAK_UNKNOWN_LEASE": "没有可识别的有效租约，无法续租，请重新领址",
    "NAK_RELEASED": "租约已被终端释放，无法续租，请重新领址",
    "NAK_EXPIRED": "租约已过期，请重新领址",
    "NAK_TAKEN": "请求的地址已被其它终端占用",
    "NAK_BAD_IP": "请求的地址不在共享地址池中",
}


class Engine:
    def __init__(self, store: LeaseStore, clock: SimClock, sync: SyncClient):
        self.store = store
        self.clock = clock
        self.sync = sync
        self.server_id = config.SERVER_ID
        self.peer_id = "B" if self.server_id == "A" else "A"
        self.ttl = config.LEASE_TTL
        self._lock = asyncio.Lock()
        self._events: deque[dict] = deque(maxlen=100)
        self._seq = itertools.count(1)

    def log(self, kind: str, detail: str) -> None:
        self._events.appendleft(
            {"seq": next(self._seq), "sim_now": self.clock.now(), "kind": kind, "detail": detail}
        )

    # ---------- 基础判定 ----------
    def _is_active(self, lease: dict) -> bool:
        return lease["expires_at"] > self.clock.now()

    def _next_version(self, mac: str, existing: dict | None = None) -> int:
        """新租约版本号：必须同时压过本地旧租约与已落盘的释放 tombstone。

        释放后重新领址时若版本从 1 重新计数，对端仍持有的释放前副本（版本更高）
        会在重连对账时盖掉新租约；因此版本取 max(旧租约, tombstone) + 1。
        """
        tomb = self.store.get_tombstone(mac)
        return max(
            existing["version"] if existing else 0,
            tomb["version"] if tomb else 0,
        ) + 1

    def _active_leased_ips(self) -> set[str]:
        return {l["ip"] for l in self.store.all_leases() if self._is_active(l)}

    def _available_ips(self) -> list[str]:
        """本端当前可发：holder=本端 且 无有效租约。"""
        leased = self._active_leased_ips()
        return sorted(ip for ip in self.store.held_ips() if ip not in leased)

    def pool_snapshot(self) -> dict:
        now = self.clock.now()
        leased = self._active_leased_ips()
        addresses = []
        for row in self.store.list_addresses():
            addresses.append(
                {
                    "ip": row["ip"],
                    "owner": row["owner"],
                    "holder": row["holder"],
                    "held_here": row["holder"] == self.server_id,
                    "leased": row["ip"] in leased,
                }
            )
        return {
            "server_id": self.server_id,
            "sim_now": now,
            "available": sorted(ip for ip in self.store.held_ips() if ip not in leased),
            "addresses": addresses,
            "leases": [
                {
                    **l,
                    "active": l["expires_at"] > now,
                    "remaining": max(0, l["expires_at"] - now),
                }
                for l in self.store.all_leases()
            ],
            "tombstones": self.store.all_tombstones(),
        }

    # ---------- 同步开关 ----------
    async def set_link(self, online: bool) -> dict:
        with self.store.lock():
            self.store.set_kv("link_online", "1" if online else "0")
        self.log("LINK", f"同步链路已{'恢复' if online else '断开'}")
        if online:
            try:
                await self.reconcile()
            except SyncUnavailable as exc:
                self.log("RECONCILE_FAIL", str(exc))
        return {"link_online": online}

    def link_online(self) -> bool:
        return self.store.get_kv("link_online") != "0"

    async def _push_state(self, *, leases: list[dict] | None = None,
                          tombstones: list[dict] | None = None) -> None:
        """联通时把租约/释放标记 best-effort 推给对端（在现有同步超时内等确认）。

        本地已落盘：推送失败（断链、对端慢或超时）不影响本地结果，
        差额由重连后的全量对账补齐。
        """
        if not self.link_online():
            return
        try:
            await asyncio.to_thread(
                self.sync.reconcile,
                server_id=self.server_id,
                leases=leases or [],
                tombstones=tombstones or [],
                addresses=self.store.list_addresses(),
            )
        except SyncUnavailable as exc:
            self.log("SYNC_FAIL", f"状态推送失败（本地已确认，待对账补齐）: {exc}")
        except Exception as exc:  # noqa: BLE001 - 推送是 best-effort，不能反过来拖垮本地已确认的结果
            self.log("SYNC_FAIL", f"状态推送异常（本地已确认，待对账补齐）: {exc!r}")

    async def _push_lease(self, lease: dict) -> None:
        """联通时把单条租约 best-effort 推给对端。"""
        await self._push_state(leases=[lease])

    async def _push_tombstone(self, tombstone: dict) -> None:
        """联通时把单条释放标记 best-effort 推给对端。"""
        await self._push_state(tombstones=[tombstone])

    # ---------- 领址 ----------
    async def _borrow_from_peer(self, wanted_ip: str | None = None) -> str | None:
        result = await asyncio.to_thread(
            self.sync.borrow, server_id=self.server_id, wanted_ip=wanted_ip
        )
        ip = result.get("ip")
        if not ip:
            return None
        with self.store.lock():
            self.store.hold_address(ip, self.server_id)
        self.log("BORROW", f"向 {self.peer_id} 借到空闲地址 {ip}")
        return ip

    async def _allocate(self, requested_ip: str | None) -> tuple[str | None, str | None]:
        """返回 (ip, 失败原因码)。"""
        with self.store.lock():
            local_free = self._available_ips()

        if requested_ip is not None:
            addr = self.store.get_address(requested_ip)
            if addr is None:
                return None, "NAK_BAD_IP"
            lease_on_ip = self.store.get_lease_by_ip(requested_ip)
            if lease_on_ip and self._is_active(lease_on_ip):
                return None, "NAK_TAKEN"
            if addr["holder"] == self.server_id:
                return requested_ip, None
            # 想要的地址在对端手里
            if not self.link_online():
                return None, "NOT_HOLDER"
            borrowed = await self._borrow_from_peer(wanted_ip=requested_ip)
            if borrowed != requested_ip:
                return None, "NOT_HOLDER"
            return requested_ip, None

        if local_free:
            return local_free[0], None

        # 本地耗尽：联通则借，断联则失败
        if not self.link_online():
            return None, "POOL_EXHAUSTED"
        try:
            borrowed = await self._borrow_from_peer()
        except SyncUnavailable as exc:
            self.log("SYNC_FAIL", str(exc))
            return None, "POOL_EXHAUSTED"
        if borrowed is None:
            return None, "PEER_EXHAUSTED"
        return borrowed, None

    async def discover(self, mac: str) -> dict:
        async with self._lock:
            now = self.clock.now()
            existing = self.store.get_lease(mac)
            if existing and self._is_active(existing):
                # 已有有效租约：DISCOVER 直接续租该地址（RFC 重新确认语义）
                existing["expires_at"] = now + self.ttl
                existing["version"] = self._next_version(mac, existing)
                existing["server_id"] = self.server_id
                with self.store.lock():
                    self.store.upsert_lease(**existing)
                self.log("DISCOVER", f"{mac} 已有有效租约，重确认 {existing['ip']}")
                await self._push_lease(existing)
                return {"ok": True, "ip": existing["ip"], "expires_at": existing["expires_at"],
                        "lease_ttl": self.ttl, "reason": None}

            ip, reason = await self._allocate(None)
            if ip is None:
                self.log("DISCOVER_NAK", f"{mac} 领址失败: {REASONS[reason]}")
                return {"ok": False, "ip": None, "expires_at": None, "lease_ttl": None,
                        "reason": reason, "reason_text": REASONS[reason]}

            lease = {"mac": mac, "ip": ip, "expires_at": now + self.ttl,
                     "server_id": self.server_id, "version": self._next_version(mac, existing)}
            with self.store.lock():
                self.store.upsert_lease(**lease)
            self.log("DISCOVER", f"{mac} 领到 {ip}，到期模拟时刻 {lease['expires_at']}")
            await self._push_lease(lease)
            return {"ok": True, "ip": ip, "expires_at": lease["expires_at"],
                    "lease_ttl": self.ttl, "reason": None}

    async def request(self, mac: str, requested_ip: str | None = None) -> dict:
        """REQUEST：校验 DISCOVER 给出的地址 / 携带 requested-ip 的请求。"""
        async with self._lock:
            now = self.clock.now()
            existing = self.store.get_lease(mac)
            target = requested_ip or (existing["ip"] if existing else None)
            if target is None:
                return self._nak("NAK_UNKNOWN_LEASE", mac)

            addr = self.store.get_address(target)
            if addr is None:
                return self._nak("NAK_BAD_IP", mac)

            lease_on_ip = self.store.get_lease_by_ip(target)
            if lease_on_ip and lease_on_ip["mac"] != mac and self._is_active(lease_on_ip):
                return self._nak("NAK_TAKEN", mac)

            if existing and existing["ip"] == target:
                if not self._is_active(existing):
                    # 过期重新发放：同一地址可再次分配给同一终端
                    existing["expires_at"] = now + self.ttl
                    existing["version"] = self._next_version(mac, existing)
                    existing["server_id"] = self.server_id
                    with self.store.lock():
                        self.store.upsert_lease(**existing)
                    self.log("REQUEST", f"{mac} 过期租约重新发放 {target}")
                    await self._push_lease(existing)
                    return self._ack(existing)
                # 有效租约确认
                existing["expires_at"] = now + self.ttl
                existing["version"] = self._next_version(mac, existing)
                existing["server_id"] = self.server_id
                with self.store.lock():
                    self.store.upsert_lease(**existing)
                self.log("REQUEST", f"{mac} 确认租约 {target}")
                await self._push_lease(existing)
                return self._ack(existing)

            # 该 mac 没有对应租约：走统一分配逻辑（含对端持有地址的定向借址）
            ip, reason = await self._allocate(target)
            if ip is None:
                return self._nak(reason, mac)
            lease = {"mac": mac, "ip": target, "expires_at": now + self.ttl,
                     "server_id": self.server_id, "version": self._next_version(mac, None)}
            with self.store.lock():
                self.store.upsert_lease(**lease)
            self.log("REQUEST", f"{mac} 新确认 {target}")
            await self._push_lease(lease)
            return self._ack(lease)

    async def renew(self, mac: str) -> dict:
        """DHCPRENEW：断联期间在任一侧确认的租约，重连后可在任一侧续租。

        已释放的租约（存在 tombstone）明确拒绝续租，防止终端续上一笔本应作废的租约。
        """
        async with self._lock:
            lease = self.store.get_lease(mac)
            if lease is None:
                if self.store.get_tombstone(mac) is not None:
                    return self._nak("NAK_RELEASED", mac)
                return self._nak("NAK_UNKNOWN_LEASE", mac)
            now = self.clock.now()
            lease["expires_at"] = now + self.ttl
            lease["version"] = self._next_version(mac, lease)
            lease["server_id"] = self.server_id
            with self.store.lock():
                self.store.upsert_lease(**lease)
            self.log("RENEW", f"{mac} 在 {self.server_id} 侧续租 {lease['ip']} 至 {lease['expires_at']}")
            await self._push_lease(lease)
            return self._ack(lease)

    async def release(self, mac: str) -> dict:
        """释放租约：先在本机 SQLite 事务里落 tombstone + 删租约，再 best-effort 通知对端。

        - 断联时：本地落盘即确认，本端持有的地址随即可重新发放，
          tombstone 留在 SQLite 卷里，即使本端随后重启，重连对账时仍会传播给对端；
        - 联通时：在现有同步超时内等对端确认，超时/失败仍按本地释放成功处理；
        - 幂等：重复释放以已落盘的 tombstone 为准，直接确认。
        """
        async with self._lock:
            lease = self.store.get_lease(mac)
            if lease is None:
                tomb = self.store.get_tombstone(mac)
                if tomb is not None:
                    self.log("RELEASE",
                             f"{mac} 租约此前已释放（tombstone v{tomb['version']}），重复释放幂等确认")
                    return {"ok": True, "released": tomb["ip"]}
                self.log("RELEASE", f"{mac} 无租约，忽略")
                return {"ok": True, "released": None}
            tomb_version = lease["version"] + 1
            with self.store.lock():
                self.store.release_lease(
                    mac, ip=lease["ip"], version=tomb_version,
                    released_at=self.clock.now(), server_id=self.server_id,
                )
            self.log("RELEASE",
                     f"{mac} 释放 {lease['ip']}（tombstone v{tomb_version} 已落盘），地址回到本端可发集合")
            if self.link_online():
                await self._push_tombstone(self.store.get_tombstone(mac))
            return {"ok": True, "released": lease["ip"]}

    def _ack(self, lease: dict) -> dict:
        return {"ok": True, "ip": lease["ip"], "expires_at": lease["expires_at"],
                "lease_ttl": self.ttl, "reason": None}

    def _nak(self, reason: str, mac: str) -> dict:
        self.log("NAK", f"{mac} 被拒: {REASONS.get(reason, reason)}")
        return {"ok": False, "ip": None, "expires_at": None, "lease_ttl": None,
                "reason": reason, "reason_text": REASONS.get(reason, reason)}

    # ---------- 对端内部接口的服务端实现 ----------
    def internal_borrow(self, requester: str, wanted_ip: str | None = None) -> dict:
        with self.store.lock():
            free = self._available_ips()
            if wanted_ip is not None:
                if wanted_ip not in free:
                    return {"ip": None}
                ip = wanted_ip
            else:
                if not free:
                    return {"ip": None}
                ip = free[0]
            self.store.hold_address(ip, requester)
        self.log("LEND", f"把空闲地址 {ip} 借给 {requester}")
        return {"ip": ip}

    def internal_return(self, ip: str, requester: str) -> dict:
        addr = self.store.get_address(ip)
        if addr and addr["holder"] == requester:
            with self.store.lock():
                self.store.hold_address(ip, self.server_id)
            self.log("RETURN", f"{requester} 归还 {ip}")
        return {"ok": True}

    def _merge_tombstone(self, tomb: dict, notes: list[str]) -> None:
        """并入一条释放标记：版本高者胜（调用方须已持有 store 锁）。"""
        local = self.store.get_tombstone(tomb["mac"])
        if local is None or tomb["version"] > local["version"]:
            self.store.upsert_tombstone(
                tomb["mac"], tomb.get("ip", ""), tomb["version"],
                tomb.get("released_at", 0), tomb.get("server_id", "?"),
            )
            notes.append(f"并入释放标记 {tomb['mac']} v{tomb['version']}")

    def internal_reconcile(self, peer_leases: list[dict], peer_addresses: list[dict],
                           peer_tombstones: list[dict] | None = None) -> dict:
        """合并对端数据；返回本端全量数据（含 tombstone）供对端反向合并。

        归并顺序：先释放标记、再地址、最后租约——释放前生成的旧快照即使晚到，
        其中的租约也会被本端 tombstone 挡下，不会复活、更不会盖掉新租约。
        """
        merged_notes: list[str] = []
        with self.store.lock():
            # 0) 释放标记：显式 tombstone 列表 + 兼容旧版内联在租约里的 tombstone 条目
            for tomb in peer_tombstones or []:
                self._merge_tombstone(tomb, merged_notes)
            live_leases: list[dict] = []
            for incoming in peer_leases:
                if incoming.get("tombstone") or incoming.get("expires_at", 0) == 0:
                    self._merge_tombstone(
                        {"mac": incoming["mac"], "ip": incoming.get("ip", ""),
                         "version": incoming["version"], "released_at": 0,
                         "server_id": incoming.get("server_id", "?")},
                        merged_notes,
                    )
                else:
                    live_leases.append(incoming)

            # 1) tombstone 清杀本地租约：版本 <= tombstone 的一律删除（平手算释放赢）
            for tomb in self.store.all_tombstones():
                local = self.store.get_lease(tomb["mac"])
                if local and local["version"] <= tomb["version"]:
                    self.store.delete_lease(local["mac"])
                    merged_notes.append(
                        f"释放标记生效：删除 {local['mac']} 的租约 {local['ip']}"
                        f"（租约 v{local['version']} <= tombstone v{tomb['version']}）"
                    )

            # 2) 地址持有关系并集
            #    保护规则：本端若有该 IP 的有效租约（如借址后已发放），持有关系不被旧视图覆盖
            active_ip_holders = {l["ip"] for l in self.store.all_leases() if self._is_active(l)}
            for row in peer_addresses:
                local = self.store.get_address(row["ip"])
                if local is None:
                    self.store.hold_address(row["ip"], row["holder"])
                elif local["holder"] != row["holder"]:
                    if local["ip"] in active_ip_holders and local["holder"] == self.server_id:
                        # 本端正在使用该地址，保留本端持有；待租约释放/过期后再回归属方
                        continue
                    self.store.hold_address(row["ip"], row["holder"])

            # 3) 租约按 version 归并；被 tombstone 覆盖的迟到副本直接丢弃
            for incoming in live_leases:
                tomb = self.store.get_tombstone(incoming["mac"])
                if tomb and incoming["version"] <= tomb["version"]:
                    merged_notes.append(
                        f"忽略 {incoming['mac']} 的迟到旧租约 {incoming['ip']}"
                        f"（v{incoming['version']} <= tombstone v{tomb['version']}）"
                    )
                    continue
                local = self.store.get_lease(incoming["mac"])
                if local is None or incoming["version"] > local["version"]:
                    self.store.upsert_lease(
                        incoming["mac"], incoming["ip"], incoming["expires_at"],
                        incoming["server_id"], incoming["version"],
                    )
                elif incoming["version"] == local["version"] and incoming["ip"] != local["ip"]:
                    # 同版本不同 IP（理论上不会出现，防御性处理）
                    winner = incoming if incoming["mac"] >= local["mac"] else local
                    self.store.upsert_lease(
                        winner["mac"], winner["ip"], winner["expires_at"],
                        winner["server_id"], winner["version"],
                    )

            # 4) split-brain 检测：同一 IP 上出现两份不同 mac 的有效租约。
            #    被裁掉的租约转 tombstone，防止对端下次对账把它再推回来（复活抖动）。
            by_ip: dict[str, list[dict]] = {}
            for lease in self.store.all_leases():
                if self._is_active(lease):
                    by_ip.setdefault(lease["ip"], []).append(lease)
            for ip, holders in by_ip.items():
                if len(holders) > 1:
                    holders.sort(key=lambda l: (-l["version"], l["mac"]))
                    keep, drop = holders[0], holders[1:]
                    for d in drop:
                        self.store.release_lease(
                            d["mac"], ip=d["ip"], version=d["version"] + 1,
                            released_at=self.clock.now(), server_id=self.server_id,
                        )
                        merged_notes.append(
                            f"split-brain: {ip} 同时租给 {keep['mac']}/{d['mac']}，"
                            f"保留高版本 {keep['mac']}(v{keep['version']})，"
                            f"{d['mac']} 的租约转释放标记防复活"
                        )

            snapshot = {
                "leases": self.store.all_leases(),
                "addresses": self.store.list_addresses(),
                "tombstones": self.store.all_tombstones(),
            }
        if merged_notes:
            for note in merged_notes:
                self.log("RECONCILE", note)
        self.log("RECONCILE",
                 f"已并入对端 {len(peer_leases)} 条租约、{len(peer_tombstones or [])} 条释放标记")
        return snapshot

    async def reconcile(self) -> dict:
        if not self.link_online():
            return {"ok": False, "detail": "链路断开"}
        with self.store.lock():
            payload_leases = self.store.all_leases()
            payload_tombstones = self.store.all_tombstones()
            payload_addresses = self.store.list_addresses()
        snapshot = await asyncio.to_thread(
            self.sync.reconcile,
            server_id=self.server_id,
            leases=payload_leases,
            tombstones=payload_tombstones,
            addresses=payload_addresses,
        )
        self.internal_reconcile(snapshot["leases"], snapshot["addresses"],
                                snapshot.get("tombstones"))
        return {"ok": True}

    def events(self, limit: int = 30) -> list[dict]:
        return list(self._events)[:limit]
