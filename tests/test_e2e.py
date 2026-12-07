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
    common = {
        "LEASE_TTL": "120",
    }
    procs = []
    logs = []
    for sid, port, udp, peer, db in [
        ("A", 9101, 6767, B_HTTP, "a.db"),
        ("B", 9102, 6768, A_HTTP, "b.db"),
    ]:
        e = env | common | {
            "SERVER_ID": sid,
            "PEER_API": peer,
            "UDP_PORT": str(udp),
            "DB_PATH": str(data_dir / db),
            "SERVER_IP": f"10.0.0.{1 if sid == 'A' else 2}",
        }
        log_f = open(log_dir / f"server-{sid.lower()}.log", "w")
        logs.append(log_f)
        procs.append(subprocess.Popen(
            [sys.executable, "-m", "uvicorn", "app.main:app", "--host", "127.0.0.1", "--port", str(port)],
            cwd=ROOT, env=e, stdout=log_f, stderr=subprocess.STDOUT, text=True,
        ))
    try:
        _wait_healthy(A_HTTP)
        _wait_healthy(B_HTTP)
        yield
    finally:
        for p in procs:
            p.terminate()
        for p in procs:
            try:
                p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                p.kill()
        for f in logs:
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
