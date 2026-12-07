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

    def reconcile(self, *, server_id, leases, addresses):
        self._check()
        return self.peer.internal_reconcile(leases, addresses)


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
