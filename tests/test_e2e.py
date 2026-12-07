"""端到端测试：真实 uvicorn 双进程 + 真实 UDP 报文（DISCOVER/OFFER/REQUEST/ACK）。"""
from __future__ import annotations

import os
import socket
import subprocess
import sys
import time
from pathlib import Path

import httpx
import pytest

from app import dhcp_codec as codec
from scripts.udp_probe import full_handshake, renew, release

ROOT = Path(__file__).resolve().parents[1]
A_HTTP, B_HTTP = "http://127.0.0.1:9101", "http://127.0.0.1:9102"
A_UDP, B_UDP = ("127.0.0.1", 6767), ("127.0.0.1", 6768)


def _wait_healthy(base: str, timeout: float = 15.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            r = httpx.get(base + "/health", timeout=1)
            if r.status_code == 200:
                return
        except httpx.HTTPError:
            pass
        time.sleep(0.3)
    raise RuntimeError(f"{base} 未在 {timeout}s 内就绪")


@pytest.fixture(scope="module")
def servers(tmp_path_factory):
    data_dir = tmp_path_factory.mktemp("dhcp-data")
    log_dir = tmp_path_factory.mktemp("dhcp-logs")
    # 子进程需要继承当前解释器可见的全部路径（本机依赖装在独立 target 目录时尤其重要）
    extra_paths = [p for p in sys.path if p and p not in ("", ".")]
    env = os.environ.copy()
    env["PYTHONPATH"] = os.pathsep.join([str(ROOT), *extra_paths])
    specs = {
        "A": {"port": 9101, "udp": 6767, "peer": B_HTTP, "db": "a.db", "ip": "10.0.0.1"},
        "B": {"port": 9102, "udp": 6768, "peer": A_HTTP, "db": "b.db", "ip": "10.0.0.2"},
    }
    bases = {"A": A_HTTP, "B": B_HTTP}
    cluster = {"procs": {}, "logs": []}

    def spawn(sid: str) -> None:
        spec = specs[sid]
        e = env | {
            "SERVER_ID": sid,
            "PEER_API": spec["peer"],
            "UDP_PORT": str(spec["udp"]),
            "DB_PATH": str(data_dir / spec["db"]),
            "SERVER_IP": spec["ip"],
            "LEASE_TTL": "120",
        }
        log_f = open(log_dir / f"server-{sid.lower()}.log", "a")
        cluster["logs"].append(log_f)
        cluster["procs"][sid] = subprocess.Popen(
            [sys.executable, "-m", "uvicorn", "app.main:app", "--host", "127.0.0.1",
             "--port", str(spec["port"])],
            cwd=ROOT, env=e, stdout=log_f, stderr=subprocess.STDOUT, text=True,
        )

    def restart(sid: str) -> None:
        """杀掉并原地重启指定服务器（同一 SQLite 卷，模拟断联期间宕机重启）。"""
        p = cluster["procs"][sid]
        p.terminate()
        try:
            p.wait(timeout=8)
        except subprocess.TimeoutExpired:
            p.kill()
            p.wait(timeout=5)
        spawn(sid)
        _wait_healthy(bases[sid])

    cluster["restart"] = restart
    try:
        spawn("A")
        spawn("B")
        _wait_healthy(A_HTTP)
        _wait_healthy(B_HTTP)
        yield cluster
    finally:
        for p in cluster["procs"].values():
            p.terminate()
        for p in cluster["procs"].values():
            try:
                p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                p.kill()
        for f in cluster["logs"]:
            f.close()


def _post(base, path, payload=None):
    return httpx.post(base + path, json=payload or {}, timeout=5).json()


def _get(base, path):
    return httpx.get(base + path, timeout=5).json()


def test_01_udp_full_handshake_and_borrow(servers):
    # A 先通过真实 UDP 发完自己的 5 个地址
    for i in range(1, 6):
        mac = f"02:00:00:e2:00:{i:02x}"
        offer, ack = full_handshake(A_UDP, mac)
        assert offer == ack and offer.startswith("10.0.0.1")
    # 第 6 个走 UDP，应触发向 B 借址
    offer, ack = full_handshake(A_UDP, "02:00:00:e2:00:06")
    assert offer == ack
    held_by_a = {row["ip"] for row in _get(A_HTTP, "/status")["addresses"] if row["held_here"]}
    assert ack in held_by_a


def test_02_partition_allocate_and_nak(servers):
    _post(A_HTTP, "/control/link", {"online": False})
    _post(B_HTTP, "/control/link", {"online": False})
    # 断联：A 已无地址（5 自有 + 1 借出均在用），领址失败原因可读
    r = _post(A_HTTP, "/dhcp/discover", {"mac": "02:00:00:e2:00:aa"})
    assert r["ok"] is False and r["reason"] == "POOL_EXHAUSTED"
    assert "无法向对端借址" in r["reason_text"]

    # 断联：B 还能发自己掌握的（被借走 1 个，剩 4 个）
    for i in range(7, 11):
        r = _post(B_HTTP, "/dhcp/discover", {"mac": f"02:00:00:e2:00:{i:02x}"})
        assert r["ok"]
    r = _post(B_HTTP, "/dhcp/discover", {"mac": "02:00:00:e2:00:bb"})
    assert r["ok"] is False and r["reason"] == "POOL_EXHAUSTED"

    # 断联期间 B 再确认一个新租约，供重连续租测试（先释放一个腾出地址）
    _post(B_HTTP, "/dhcp/release", {"mac": "02:00:00:e2:00:07"})
    r = _post(B_HTTP, "/dhcp/discover", {"mac": "02:00:00:e2:00:dd"})
    assert r["ok"]


def test_03_clock_advance_expiry_and_reissue(servers):
    _post(A_HTTP, "/control/advance", {"seconds": 200})
    _post(B_HTTP, "/control/advance", {"seconds": 200})
    # 全部租约过期（TTL 120）
    for side in (A_HTTP, B_HTTP):
        assert all(not l["active"] for l in _get(side, "/status")["leases"])
    # 过期地址可重新发放
    r = _post(A_HTTP, "/dhcp/discover", {"mac": "02:00:00:e2:00:cc"})
    assert r["ok"] and r["lease_ttl"] == 120


def test_04_reconnect_reconcile_and_cross_side_renew(servers):
    _post(A_HTTP, "/control/link", {"online": True})
    _post(B_HTTP, "/control/link", {"online": True})
    time.sleep(1.5)  # 等后台对账
    # B 侧断联期间发的租约在 A 侧可见并可续租（HTTP + 真实 UDP 两种方式）
    lease = _get(A_HTTP, "/dhcp/lease/02:00:00:e2:00:dd")["lease"]
    assert lease is not None
    r = _post(A_HTTP, "/dhcp/renew", {"mac": "02:00:00:e2:00:dd"})
    assert r["ok"]
    pkt = renew(A_UDP, "02:00:00:e2:00:dd")
    assert pkt["msg_type"] == codec.MSG_ACK
    # 同一 IP 至多一份有效租约
    status = _get(A_HTTP, "/status")
    active_ips = [l["ip"] for l in status["leases"] if l["active"]]
    assert len(active_ips) == len(set(active_ips))


def test_05_udp_release(servers):
    mac = "02:00:00:e2:00:01"
    before = _get(A_HTTP, f"/dhcp/lease/{mac}")["lease"]
    assert before is not None
    pkt = release(A_UDP, mac)
    assert pkt["msg_type"] == codec.MSG_ACK
    assert _get(A_HTTP, f"/dhcp/lease/{mac}")["lease"] is None


def test_06_internal_endpoints_blocked_while_partitioned(servers):
    _post(A_HTTP, "/control/link", {"online": False})
    r = httpx.post(A_HTTP + "/internal/borrow", json={"server_id": "B"}, timeout=5)
    assert r.status_code == 503
    _post(A_HTTP, "/control/link", {"online": True})


def test_07_available_list_reflects_state(servers):
    sa, sb = _get(A_HTTP, "/status"), _get(B_HTTP, "/status")
    assert "available" in sa and isinstance(sa["available"], list)
    # 可发集合中的地址确实没有有效租约
    leased = {l["ip"] for l in sa["leases"] if l["active"]}
    assert set(sa["available"]).isdisjoint(leased)
    # 失败原因字典完整可读
    assert "POOL_EXHAUSTED" in sa["reasons"]


def test_08_partition_release_restart_and_reconcile(servers):
    """断联释放 -> 释放端重启（同一 SQLite 卷）-> 重连对账：两台都查不到该租约。"""
    mac = "02:00:00:08:00:01"
    _post(A_HTTP, "/control/link", {"online": True})
    _post(B_HTTP, "/control/link", {"online": True})
    r = _post(A_HTTP, "/dhcp/discover", {"mac": mac})
    assert r["ok"]
    ip = r["ip"]
    _post(A_HTTP, "/control/reconcile")
    _post(B_HTTP, "/control/reconcile")
    assert _get(B_HTTP, f"/dhcp/lease/{mac}")["lease"] is not None  # 两台已有同一笔租约

    # 断联，A 侧经真实 UDP RELEASE 释放，本端立即确认、地址立即可重新发放
    _post(A_HTTP, "/control/link", {"online": False})
    _post(B_HTTP, "/control/link", {"online": False})
    pkt = release(A_UDP, mac)
    assert pkt["msg_type"] == codec.MSG_ACK
    assert _get(A_HTTP, f"/dhcp/lease/{mac}")["lease"] is None
    assert _get(A_HTTP, f"/dhcp/lease/{mac}")["tombstone"] is not None
    assert ip in _get(A_HTTP, "/status")["available"]
    # B 断联中仍持有旧副本
    assert _get(B_HTTP, f"/dhcp/lease/{mac}")["lease"] is not None

    # 释放端 A 在断联时重启（同一 SQLite 卷）：租约与 tombstone 都在卷上
    servers["restart"]("A")
    assert _get(A_HTTP, "/health")["link_online"] is False  # 链路开关也持久化
    assert _get(A_HTTP, f"/dhcp/lease/{mac}")["lease"] is None
    assert _get(A_HTTP, f"/dhcp/lease/{mac}")["tombstone"] is not None
    _post(A_HTTP, "/control/advance", {"seconds": 200})  # 模拟时钟与 B 对齐（重启会归零）

    # 重连对账：两台都查不到该租约，续租被拒
    _post(A_HTTP, "/control/link", {"online": True})
    _post(B_HTTP, "/control/link", {"online": True})
    _post(A_HTTP, "/control/reconcile")
    _post(B_HTTP, "/control/reconcile")
    assert _get(A_HTTP, f"/dhcp/lease/{mac}")["lease"] is None
    assert _get(B_HTTP, f"/dhcp/lease/{mac}")["lease"] is None
    ra = _post(A_HTTP, "/dhcp/renew", {"mac": mac})
    rb = _post(B_HTTP, "/dhcp/renew", {"mac": mac})
    assert ra["ok"] is False and ra["reason"] == "NAK_RELEASED"
    assert rb["ok"] is False and rb["reason"] == "NAK_RELEASED"


def test_09_reacquire_after_release_converges_on_both_sides(servers):
    """断联释放后终端在释放端重领新地址：重连对账后两台都按新租约办理。"""
    mac, other = "02:00:00:09:00:01", "02:00:00:09:00:02"
    _post(A_HTTP, "/control/link", {"online": True})
    _post(B_HTTP, "/control/link", {"online": True})
    r = _post(A_HTTP, "/dhcp/discover", {"mac": mac})
    assert r["ok"]
    old_ip = r["ip"]
    _post(A_HTTP, "/dhcp/renew", {"mac": mac})  # 抬高版本，模拟租约已存续一段时间
    _post(A_HTTP, "/control/reconcile")
    _post(B_HTTP, "/control/reconcile")
    assert _get(B_HTTP, f"/dhcp/lease/{mac}")["lease"]["ip"] == old_ip

    _post(A_HTTP, "/control/link", {"online": False})
    _post(B_HTTP, "/control/link", {"online": False})
    _post(A_HTTP, "/dhcp/release", {"mac": mac})
    r_other = _post(A_HTTP, "/dhcp/discover", {"mac": other})  # 其它终端领走旧地址
    assert r_other["ok"] and r_other["ip"] == old_ip
    r_new = _post(A_HTTP, "/dhcp/discover", {"mac": mac})  # 原终端在释放端重领新地址
    assert r_new["ok"] and r_new["ip"] != old_ip
    new_ip = r_new["ip"]

    _post(A_HTTP, "/control/link", {"online": True})
    _post(B_HTTP, "/control/link", {"online": True})
    _post(A_HTTP, "/control/reconcile")
    _post(B_HTTP, "/control/reconcile")
    for base in (A_HTTP, B_HTTP):
        lease = _get(base, f"/dhcp/lease/{mac}")["lease"]
        assert lease is not None and lease["ip"] == new_ip
        assert _get(base, f"/dhcp/lease/{other}")["lease"]["ip"] == old_ip
        # 同一 IP 至多一份有效租约
        ips = [l["ip"] for l in _get(base, "/status")["leases"] if l["active"]]
        assert len(ips) == len(set(ips))


def test_10_late_pre_release_snapshot_cannot_resurrect(servers):
    """释放前生成的对端快照晚到（注入 /internal/reconcile），不得改变释放结果。"""
    mac = "02:00:00:10:00:01"
    _post(A_HTTP, "/control/link", {"online": True})
    _post(B_HTTP, "/control/link", {"online": True})
    r = _post(A_HTTP, "/dhcp/discover", {"mac": mac})
    assert r["ok"]
    _post(A_HTTP, "/control/reconcile")
    _post(B_HTTP, "/control/reconcile")
    # B 在释放前生成的全量快照（含该租约）
    stale = {
        "server_id": "B",
        "leases": _get(B_HTTP, "/status")["leases"],
        "addresses": _get(B_HTTP, "/status")["addresses"],
        "tombstones": [],
    }
    assert any(l["mac"] == mac for l in stale["leases"])

    _post(A_HTTP, "/control/link", {"online": False})
    _post(B_HTTP, "/control/link", {"online": False})
    _post(A_HTTP, "/dhcp/release", {"mac": mac})
    _post(A_HTTP, "/control/link", {"online": True})
    _post(B_HTTP, "/control/link", {"online": True})

    # 迟到快照送达 A：旧租约不得复活
    httpx.post(A_HTTP + "/internal/reconcile", json=stale, timeout=5).raise_for_status()
    assert _get(A_HTTP, f"/dhcp/lease/{mac}")["lease"] is None
    # 双向对账后两台都查不到
    _post(A_HTTP, "/control/reconcile")
    _post(B_HTTP, "/control/reconcile")
    assert _get(A_HTTP, f"/dhcp/lease/{mac}")["lease"] is None
    assert _get(B_HTTP, f"/dhcp/lease/{mac}")["lease"] is None
