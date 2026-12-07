"""引擎级双机一致性测试：用两个真实 Engine 实例 + 内存假同步客户端，不依赖网络。"""
from __future__ import annotations

import asyncio

import pytest

from app import config
from app.clock import SimClock
from app.engine import Engine
from app.storage import LeaseStore

POOL = [f"10.0.0.{i}" for i in range(11, 21)]
OWNED_A = POOL[:5]
OWNED_B = POOL[5:]


class FakeSync:
    """把对端 engine 直连起来，online=False 时模拟链路断开。"""
    def __init__(self, peer: Engine, online: dict):
        self.peer = peer
        self.online = online

    def _check(self):
        if not self.online["v"]:
            from app.sync_client import SyncUnavailable
            raise SyncUnavailable("链路断开（演练注入）")

    def borrow(self, *, server_id, wanted_ip=None):
        self._check()
        return self.peer.internal_borrow(server_id, wanted_ip)

    def return_address(self, *, ip, server_id):
        self._check()
        return self.peer.internal_return(ip, server_id)

    def reconcile(self, *, server_id, leases, addresses, tombstones=None):
        self._check()
        return self.peer.internal_reconcile(leases, addresses, tombstones)


@pytest.fixture
def pair(tmp_path):
    online = {"v": True}
    clock_a = SimClock()
    clock_b = SimClock()
    store_a = LeaseStore(str(tmp_path / "a.db"), "A", POOL, OWNED_A)
    store_b = LeaseStore(str(tmp_path / "b.db"), "B", POOL, OWNED_B)
    eng_a = Engine(store_a, clock_a, None)  # type: ignore[arg-type]
    eng_b = Engine(store_b, clock_b, None)  # type: ignore[arg-type]
    eng_a.sync = FakeSync(eng_b, online)
    eng_b.sync = FakeSync(eng_a, online)
    eng_a.ttl = eng_b.ttl = 120
    return eng_a, eng_b, online


def _run(coro):
    return asyncio.run(coro)


def test_initial_split(pair):
    a, b, _ = pair
    assert len(a.pool_snapshot()["available"]) == 5
    assert len(b.pool_snapshot()["available"]) == 5


def test_borrow_when_exhausted(pair):
    a, b, _ = pair
    # A 的 5 个地址发完
    for i in range(5):
        r = _run(a.discover(f"02:00:00:00:01:{i:02x}"))
        assert r["ok"] and r["ip"] in OWNED_A
    assert a.pool_snapshot()["available"] == []
    # 第 6 个：联通，向 B 借
    r = _run(a.discover("02:00:00:00:01:99"))
    assert r["ok"] and r["ip"] in OWNED_B
    assert r["ip"] in a.store.held_ips()
    # B 侧该地址已不再可发
    assert r["ip"] not in b.pool_snapshot()["available"]


def test_partition_both_allocate_no_duplicate_active_lease(pair):
    a, b, online = pair
    online["v"] = False
    _run(a.set_link(False))
    _run(b.set_link(False))

    # 各发各的 5 个
    a_macs = [f"02:00:00:aa:00:{i:02x}" for i in range(1, 6)]
    b_macs = [f"02:00:00:bb:00:{i:02x}" for i in range(1, 6)]
    a_ips, b_ips = set(), set()
    for mac in a_macs:
        r = _run(a.discover(mac))
        assert r["ok"]
        a_ips.add(r["ip"])
    for mac in b_macs:
        r = _run(b.discover(mac))
        assert r["ok"]
        b_ips.add(r["ip"])
    assert a_ips == set(OWNED_A)
    assert b_ips == set(OWNED_B)
    assert a_ips.isdisjoint(b_ips)

    # 两边都耗尽：断联借不到 -> NAK
    r = _run(a.discover("02:00:00:cc:00:01"))
    assert not r["ok"] and r["reason"] == "POOL_EXHAUSTED"
    r = _run(b.discover("02:00:00:cc:00:02"))
    assert not r["ok"] and r["reason"] == "POOL_EXHAUSTED"


def test_reconnect_renew_lease_from_other_side(pair):
    a, b, online = pair
    online["v"] = False
    _run(a.set_link(False))
    _run(b.set_link(False))
    r = _run(b.discover("02:00:00:dd:00:01"))
    assert r["ok"]
    ip = r["ip"]

    # 重连对账
    online["v"] = True
    _run(a.set_link(True))
    _run(b.set_link(True))
    _run(a.reconcile())

    lease_on_a = a.store.get_lease("02:00:00:dd:00:01")
    assert lease_on_a is not None and lease_on_a["ip"] == ip
    # 在 A 侧续租 B 侧发的租约
    rn = _run(a.renew("02:00:00:dd:00:01"))
    assert rn["ok"] and rn["ip"] == ip
    _run(b.reconcile())
    assert b.store.get_lease("02:00:00:dd:00:01")["version"] == lease_on_a["version"] + 1


def test_expired_address_can_be_reissued(pair):
    a, b, _ = pair
    r = _run(a.discover("02:00:00:ee:00:01"))
    ip = r["ip"]
    a.clock.advance(200)  # TTL 120，已过期
    assert not a._is_active(a.store.get_lease("02:00:00:ee:00:01"))
    # 过期地址回到可发集合
    assert ip in a.pool_snapshot()["available"]
    # 重新发放给新终端
    r2 = _run(a.discover("02:00:00:ee:00:02"))
    assert r2["ok"] and r2["ip"] == ip
    active = [l for l in a.store.all_leases() if a._is_active(l)]
    assert len([l for l in active if l["ip"] == ip]) == 1


def test_same_ip_single_active_lease_under_renewal(pair):
    a, b, _ = pair
    r = _run(a.discover("02:00:00:ff:00:01"))
    ip = r["ip"]
    for _ in range(3):
        _run(a.renew("02:00:00:ff:00:01"))
    active = [l for l in a.store.all_leases() if a._is_active(l) and l["ip"] == ip]
    assert len(active) == 1 and active[0]["mac"] == "02:00:00:ff:00:01"


def test_release_makes_address_available_and_syncs(pair):
    a, b, _ = pair
    mac = "02:00:00:10:00:01"
    _run(a.discover(mac))
    _run(a.release(mac))
    assert a.store.get_lease(mac) is None
    _run(b.reconcile())
    assert b.store.get_lease(mac) is None
    # 两侧都留下持久化释放标记
    assert a.store.get_tombstone(mac) is not None
    assert b.store.get_tombstone(mac) is not None


def test_borrowed_address_not_revoked_by_periodic_reconcile(pair):
    """回归：借址并发放后，周期性全量对账不得把持有关系抢回出借方。"""
    a, b, _ = pair
    for i in range(5):
        _run(a.discover(f"02:00:00:30:00:{i:02x}"))
    r = _run(a.discover("02:00:00:30:00:05"))
    assert r["ok"] and r["ip"] in OWNED_B
    borrowed = r["ip"]
    assert a.store.get_address(borrowed)["holder"] == "A"
    # 模拟多次周期性双向对账
    for _ in range(3):
        _run(a.reconcile())
        _run(b.reconcile())
    assert a.store.get_address(borrowed)["holder"] == "A"
    assert borrowed in a.store.held_ips()
    assert borrowed not in b._available_ips()


def test_partition_leases_merge_on_reconnect(pair):
    a, b, online = pair
    online["v"] = False
    _run(a.set_link(False))
    _run(b.set_link(False))
    _run(a.discover("02:00:00:20:00:01"))
    _run(b.discover("02:00:00:20:00:02"))
    online["v"] = True
    _run(a.set_link(True))
    _run(b.set_link(True))
    _run(a.reconcile())
    _run(b.reconcile())
    assert a.store.get_lease("02:00:00:20:00:02") is not None
    assert b.store.get_lease("02:00:00:20:00:01") is not None


def test_cross_side_renew_blocked_in_partition_allowed_after_reconnect(pair):
    a, b, online = pair
    # 先断链，再让 B 在断联期间发放（A 此时不可能有该租约视图）
    online["v"] = False
    _run(a.set_link(False))
    _run(b.set_link(False))
    r = _run(b.discover("02:00:00:21:00:01"))
    assert r["ok"]
    # 断联后 A 侧没有该租约视图，续租被拒
    rn = _run(a.renew("02:00:00:21:00:01"))
    assert not rn["ok"] and rn["reason"] == "NAK_UNKNOWN_LEASE"
    # 重连对账后即可在 A 侧续租
    online["v"] = True
    _run(a.set_link(True))
    _run(b.set_link(True))
    _run(a.reconcile())
    rn = _run(a.renew("02:00:00:21:00:01"))
    assert rn["ok"] and rn["ip"] == r["ip"]


# ---------------- 释放与对账修复（持久化 tombstone） ----------------

def test_partition_release_not_resurrected_on_reconcile(pair):
    """核心回归：断联释放后重连对账，旧租约不得复活，续租必须被拒。"""
    a, b, online = pair
    mac = "02:00:00:53:00:01"
    _run(a.discover(mac))
    _run(b.reconcile())
    ip = a.store.get_lease(mac)["ip"]
    assert b.store.get_lease(mac)["ip"] == ip  # 两台已有同一笔租约

    online["v"] = False
    _run(a.set_link(False))
    _run(b.set_link(False))
    r = _run(a.release(mac))
    assert r["ok"] and r["released"] == ip
    # 断联中：本端立即查不到，本端持有的地址随即可重新发放
    assert a.store.get_lease(mac) is None
    assert ip in a.pool_snapshot()["available"]
    # 对端断联中仍持有旧副本（无法通知）
    assert b.store.get_lease(mac) is not None

    online["v"] = True
    _run(a.set_link(True))
    _run(b.set_link(True))
    _run(a.reconcile())
    _run(b.reconcile())
    assert a.store.get_lease(mac) is None
    assert b.store.get_lease(mac) is None
    # 两侧续租都被拒绝（已释放，而非“未知租约”）
    assert _run(a.renew(mac))["reason"] == "NAK_RELEASED"
    assert _run(b.renew(mac))["reason"] == "NAK_RELEASED"
    # 多轮对账后仍不复活
    _run(a.reconcile())
    _run(b.reconcile())
    assert a.store.get_lease(mac) is None and b.store.get_lease(mac) is None


def test_release_tombstone_survives_restart(tmp_path):
    """释放端在断联时重启（同一 SQLite 卷）：重连对账后两台都查不到该租约。"""
    online = {"v": True}
    clock_a, clock_b = SimClock(), SimClock()
    store_a = LeaseStore(str(tmp_path / "a.db"), "A", POOL, OWNED_A)
    store_b = LeaseStore(str(tmp_path / "b.db"), "B", POOL, OWNED_B)
    eng_a = Engine(store_a, clock_a, None)  # type: ignore[arg-type]
    eng_b = Engine(store_b, clock_b, None)  # type: ignore[arg-type]
    eng_a.sync = FakeSync(eng_b, online)
    eng_b.sync = FakeSync(eng_a, online)
    mac = "02:00:00:51:00:01"
    _run(eng_a.discover(mac))
    _run(eng_b.reconcile())
    assert eng_b.store.get_lease(mac) is not None

    # 断联 -> 释放 -> 释放端 A 重启（关闭句柄后在同一 db 文件上重建，模拟进程重启）
    online["v"] = False
    _run(eng_a.set_link(False))
    _run(eng_b.set_link(False))
    _run(eng_a.release(mac))
    store_a.close()
    store_a2 = LeaseStore(str(tmp_path / "a.db"), "A", POOL, OWNED_A)
    eng_a2 = Engine(store_a2, clock_a, None)  # type: ignore[arg-type]
    eng_a2.sync = FakeSync(eng_b, online)
    eng_b.sync = FakeSync(eng_a2, online)
    # 重启后：租约不存在、tombstone 仍在、链路开关仍是断开
    assert store_a2.get_lease(mac) is None
    assert store_a2.get_tombstone(mac) is not None
    assert not eng_a2.link_online()

    # 重连对账：两台都查不到该租约，续租被拒
    online["v"] = True
    _run(eng_a2.set_link(True))
    _run(eng_b.set_link(True))
    _run(eng_a2.reconcile())
    _run(eng_b.reconcile())
    assert store_a2.get_lease(mac) is None
    assert store_b.get_lease(mac) is None
    assert _run(eng_a2.renew(mac))["reason"] == "NAK_RELEASED"
    assert _run(eng_b.renew(mac))["reason"] == "NAK_RELEASED"


def test_reacquire_after_release_beats_stale_peer_copy(pair):
    """终端在释放端断联重领新地址：重连后两台都按新租约办理，旧地址归新占用者。"""
    a, b, online = pair
    mac, other = "02:00:00:52:00:01", "02:00:00:52:00:02"
    _run(a.discover(mac))
    _run(a.renew(mac))
    _run(a.renew(mac))  # 版本抬到 v3 并同步到 B（释放前副本版本更高，最容易盖掉新租约）
    _run(b.reconcile())
    old_ip = a.store.get_lease(mac)["ip"]
    assert b.store.get_lease(mac)["version"] == 3

    online["v"] = False
    _run(a.set_link(False))
    _run(b.set_link(False))
    _run(a.release(mac))
    _run(a.discover(other))  # 其它终端领走旧地址
    assert a.store.get_lease(other)["ip"] == old_ip
    r = _run(a.discover(mac))  # 原终端在释放端重领到新地址
    new_ip = r["ip"]
    assert new_ip != old_ip
    new_version = a.store.get_lease(mac)["version"]
    assert new_version > 3  # 压过 tombstone(v4)，必然压过 B 的 v3 旧副本

    online["v"] = True
    _run(a.set_link(True))
    _run(b.set_link(True))
    _run(a.reconcile())
    _run(b.reconcile())
    for eng in (a, b):
        lease = eng.store.get_lease(mac)
        assert lease is not None and lease["ip"] == new_ip and lease["version"] == new_version
        assert eng.store.get_lease(other)["ip"] == old_ip  # 旧地址归新占用者
        ips = [l["ip"] for l in eng.store.all_leases() if eng._is_active(l)]
        assert len(ips) == len(set(ips))  # 同一 IP 至多一份有效租约


def test_late_pre_release_snapshot_cannot_resurrect(pair):
    """释放前发出的同步快照即使晚到，也不得复活旧租约、不得盖掉新租约。"""
    a, b, online = pair
    mac, other = "02:00:00:50:00:01", "02:00:00:50:00:02"
    _run(a.discover(mac))
    _run(a.renew(mac))
    _run(b.reconcile())
    old_ip = a.store.get_lease(mac)["ip"]
    # B 在释放前生成的全量快照（含该租约 v2）
    stale_leases = b.store.all_leases()
    stale_addresses = b.store.list_addresses()
    stale_tombstones = b.store.all_tombstones()
    assert any(l["mac"] == mac for l in stale_leases)

    online["v"] = False
    _run(a.set_link(False))
    _run(b.set_link(False))
    _run(a.release(mac))
    _run(a.discover(other))  # 旧地址被其它终端领走
    r = _run(a.discover(mac))  # 原终端重领新地址
    new_ip = r["ip"]
    assert new_ip != old_ip

    # 迟到快照送达 A：不改变释放与重领结果
    a.internal_reconcile(stale_leases, stale_addresses, stale_tombstones)
    la = a.store.get_lease(mac)
    assert la is not None and la["ip"] == new_ip
    assert a.store.get_lease(other)["ip"] == old_ip

    # 重连双向对账后，两台都按新租约办理
    online["v"] = True
    _run(a.set_link(True))
    _run(b.set_link(True))
    _run(a.reconcile())
    _run(b.reconcile())
    assert a.store.get_lease(mac)["ip"] == new_ip
    assert b.store.get_lease(mac)["ip"] == new_ip


def test_released_address_reissuable_during_partition(pair):
    """断联释放后，本端持有的地址立即回到可发集合并可发给新终端。"""
    a, b, online = pair
    mac1, mac2 = "02:00:00:54:00:01", "02:00:00:54:00:02"
    _run(a.discover(mac1))
    ip = a.store.get_lease(mac1)["ip"]
    online["v"] = False
    _run(a.set_link(False))
    _run(b.set_link(False))
    _run(a.release(mac1))
    assert ip in a.pool_snapshot()["available"]
    r = _run(a.discover(mac2))
    assert r["ok"] and r["ip"] == ip


def test_duplicate_release_idempotent(pair):
    a, b, _ = pair
    mac = "02:00:00:55:00:01"
    _run(a.discover(mac))
    ip = a.store.get_lease(mac)["ip"]
    r1 = _run(a.release(mac))
    r2 = _run(a.release(mac))
    assert r1["ok"] and r2["ok"] and r2["released"] == ip
    # tombstone 版本不因重复释放而变化
    assert a.store.get_tombstone(mac)["version"] == 2
    # 从未见过的 mac 释放也直接确认
    r3 = _run(a.release("02:00:00:55:00:ff"))
    assert r3["ok"] and r3["released"] is None


def test_release_with_unreachable_peer_still_succeeds(pair):
    """对端响应慢/不可达：本地落盘后仍按释放成功处理（同步超时不拖垮释放）。"""
    from app.sync_client import SyncUnavailable

    a, b, _ = pair
    mac = "02:00:00:57:00:01"
    _run(a.discover(mac))

    class BadSync:
        def reconcile(self, **kwargs):
            raise SyncUnavailable("对端超时（演练注入）")

    a.sync = BadSync()  # 链路开关在线，但对端调用必失败
    r = _run(a.release(mac))
    assert r["ok"] and r["released"] is not None
    assert a.store.get_lease(mac) is None
    assert a.store.get_tombstone(mac) is not None


def test_split_brain_drop_not_resurrected(pair):
    """split-brain 被裁掉的租约转 tombstone，后续对账不会再被对端推回来。"""
    a, b, online = pair
    mac1, mac2 = "02:00:00:56:00:01", "02:00:00:56:00:02"
    _run(a.discover(mac1))
    ip = a.store.get_lease(mac1)["ip"]
    _run(b.reconcile())
    # 模拟时钟发散造成的 split-brain：B 上同一 IP 出现另一台终端的有效租约
    b.store.upsert_lease(mac2, ip, b.clock.now() + 120, "B", 1)
    _run(a.reconcile())  # 对端并入后检测 split-brain，裁掉 mac2 并落 tombstone
    _run(b.reconcile())
    for eng in (a, b):
        assert eng.store.get_lease(mac2) is None
        assert eng.store.get_tombstone(mac2) is not None
        assert eng.store.get_lease(mac1)["ip"] == ip
    # 多轮对账后仍不复活
    _run(a.reconcile())
    _run(b.reconcile())
    assert a.store.get_lease(mac2) is None and b.store.get_lease(mac2) is None
