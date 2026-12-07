#!/usr/bin/env python3
"""端到端演练场景脚本（通过 HTTP 控制台驱动两台服务器，另用真实 UDP 跑一遍领址/续租）。

前置：两台服务已在本机启动（见 README“本机直接运行”）。
  A: HTTP 9101 / UDP 6767
  B: HTTP 9102 / UDP 6768
"""
from __future__ import annotations

import json
import sys

import httpx

sys.path.insert(0, ".")
from scripts import udp_probe  # noqa: E402

A = "http://127.0.0.1:9101"
B = "http://127.0.0.1:9102"
A_UDP = ("127.0.0.1", 6767)
B_UDP = ("127.0.0.1", 6768)


def post(base: str, path: str, payload: dict | None = None) -> dict:
    r = httpx.post(base + path, json=payload or {}, timeout=5)
    r.raise_for_status()
    return r.json()


def get(base: str, path: str) -> dict:
    r = httpx.get(base + path, timeout=5)
    r.raise_for_status()
    return r.json()


def line(title: str) -> None:
    print(f"\n=== {title} ===")


def main() -> int:
    line("初始状态")
    print("A 可发:", get(A, "/status")["available"])
    print("B 可发:", get(B, "/status")["available"])

    line("1) 联通时 A 侧耗尽后向 B 借址（真实 UDP 四步握手）")
    for i in range(1, 7):
        mac = f"02:00:00:00:00:{i:02x}"
        offer, ack = udp_probe.full_handshake(A_UDP, mac)
        print(f"  {mac} -> OFFER {offer} / ACK {ack}")
    print("  A 可发:", get(A, "/status")["available"])
    print("  B 可发:", get(B, "/status")["available"])

    line("2) 断开同步链路，两侧各自发放")
    print(post(A, "/control/link", {"online": False}))
    r = post(A, "/dhcp/discover", {"mac": "02:00:00:00:00:aa"})
    print("  断联 A 再领（应 NAK 池耗尽）:", r.get("ok"), r.get("reason"), r.get("reason_text"))
    # B 初始 5 个，已借 1 个给 A，断联下还能发 4 个
    b_macs = [f"02:00:00:00:00:{i:02x}" for i in (7, 8, 9, 10)]
    for mac in b_macs:
        r = post(B, "/dhcp/discover", {"mac": mac})
        print(f"  断联 B 发放 {mac}:", r.get("ok"), r.get("ip"))
    r = post(B, "/dhcp/discover", {"mac": "02:00:00:00:00:bb"})
    print("  断联 B 再领（应 NAK）:", r.get("ok"), r.get("reason"), r.get("reason_text"))

    line("3) 推进模拟时钟 200s（TTL=120），租约全部过期")
    print(post(A, "/control/advance", {"seconds": 200}))
    print(post(B, "/control/advance", {"seconds": 200}))

    line("4) 重连，对账合并；过期地址重新发放")
    print(post(A, "/control/link", {"online": True}))
    import time
    time.sleep(1)
    sa, sb = get(A, "/status"), get(B, "/status")
    print("  重连后 A 租约数:", len(sa["leases"]), " B 租约数:", len(sb["leases"]))
    r = post(A, "/dhcp/discover", {"mac": "02:00:00:00:00:cc"})
    print("  A 重新发放过期地址:", r.get("ok"), r.get("ip"))

    line("5) 断联期间 B 侧确认的租约，重连后在 A 侧续租")
    print(post(A, "/control/link", {"online": False}))
    r = post(B, "/dhcp/discover", {"mac": "02:00:00:00:00:dd"})
    print("  断联 B 新租约:", r.get("ok"), r.get("ip"), "到期", r.get("expires_at"))
    print(post(A, "/control/link", {"online": True}))
    time.sleep(1)
    r = post(A, "/dhcp/renew", {"mac": "02:00:00:00:00:dd"})
    print("  重连后在 A 侧续租:", r.get("ok"), r.get("ip"), "新到期", r.get("expires_at"),
          "当前模拟时刻", get(A, "/status")["sim_now"])

    line("6) 同一地址最多一份有效租约校验")
    ips_a = [l["ip"] for l in get(A, "/status")["leases"] if l["active"]]
    dup = {ip for ip in ips_a if ips_a.count(ip) > 1}
    print("  A 侧有效租约 IP 重复集合（应为空）:", dup)

    line("7) 断联释放不复活：两台先有同一租约 -> 断联 -> A 释放 -> 重连对账")
    mac_rel = "02:00:00:00:00:e1"
    post(A, "/control/link", {"online": True})
    r = post(A, "/dhcp/discover", {"mac": mac_rel})
    rel_ip = r["ip"]
    post(A, "/control/reconcile")
    post(B, "/control/reconcile")
    print("  两台租约:", get(A, f"/dhcp/lease/{mac_rel}")["lease"]["ip"],
          get(B, f"/dhcp/lease/{mac_rel}")["lease"]["ip"])
    post(A, "/control/link", {"online": False})
    post(B, "/control/link", {"online": False})
    print("  断联释放:", post(A, "/dhcp/release", {"mac": mac_rel}))
    print("  A 可发（释放地址已回本端集合）:", get(A, "/status")["available"])
    print("  A 侧 tombstone:", get(A, f"/dhcp/lease/{mac_rel}")["tombstone"])
    print("  B 断联中仍持旧副本:", get(B, f"/dhcp/lease/{mac_rel}")["lease"] is not None)
    post(A, "/control/link", {"online": True})
    post(B, "/control/link", {"online": True})
    post(A, "/control/reconcile")
    post(B, "/control/reconcile")
    print("  重连对账后 A 租约:", get(A, f"/dhcp/lease/{mac_rel}")["lease"],
          " B 租约:", get(B, f"/dhcp/lease/{mac_rel}")["lease"])
    print("  A 续租:", post(A, "/dhcp/renew", {"mac": mac_rel}).get("reason"))
    print("  B 续租:", post(B, "/dhcp/renew", {"mac": mac_rel}).get("reason"))

    line("8) 断联释放后在释放端重领新地址：重连后两台都按新租约办理")
    mac_re, mac_other = "02:00:00:00:00:e2", "02:00:00:00:00:e3"
    post(A, "/control/link", {"online": True})
    r = post(A, "/dhcp/discover", {"mac": mac_re})
    old_ip = r["ip"]
    post(A, "/dhcp/renew", {"mac": mac_re})
    post(A, "/control/reconcile")
    post(B, "/control/reconcile")
    post(A, "/control/link", {"online": False})
    post(B, "/control/link", {"online": False})
    post(A, "/dhcp/release", {"mac": mac_re})
    r_other = post(A, "/dhcp/discover", {"mac": mac_other})
    r_new = post(A, "/dhcp/discover", {"mac": mac_re})
    print(f"  断联：其它终端领走旧地址 {r_other['ip']}，原终端重领 {r_new['ip']}")
    post(A, "/control/link", {"online": True})
    post(B, "/control/link", {"online": True})
    post(A, "/control/reconcile")
    post(B, "/control/reconcile")
    la = get(A, f"/dhcp/lease/{mac_re}")["lease"]
    lb = get(B, f"/dhcp/lease/{mac_re}")["lease"]
    print(f"  重连后两台租约: A={la['ip']}(v{la['version']}) B={lb['ip']}(v{lb['version']})"
          f"（应均为新地址 {r_new['ip']}）")

    line("9) 迟到快照注入：释放前生成的对端快照不得复活旧租约")
    mac_late = "02:00:00:00:00:e4"
    r = post(A, "/dhcp/discover", {"mac": mac_late})
    post(A, "/control/reconcile")
    post(B, "/control/reconcile")
    stale = {"server_id": "B",
             "leases": get(B, "/status")["leases"],
             "addresses": get(B, "/status")["addresses"],
             "tombstones": []}
    post(A, "/control/link", {"online": False})
    post(B, "/control/link", {"online": False})
    post(A, "/dhcp/release", {"mac": mac_late})
    post(A, "/control/link", {"online": True})
    post(B, "/control/link", {"online": True})
    httpx.post(A + "/internal/reconcile", json=stale, timeout=5).raise_for_status()
    print("  迟到快照送达后 A 租约（应为 None）:", get(A, f"/dhcp/lease/{mac_late}")["lease"])
    post(A, "/control/reconcile")
    post(B, "/control/reconcile")
    print("  对账后 B 租约（应为 None）:", get(B, f"/dhcp/lease/{mac_late}")["lease"])

    print("\n全部场景执行完毕。")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
