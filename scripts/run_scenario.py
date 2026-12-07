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

    print("\n全部场景执行完毕。")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
