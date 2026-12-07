#!/usr/bin/env python3
"""真实 UDP DHCPv4 风格客户端（仅用标准库）。

用法：
  python scripts/dhcp_client.py discover --server 127.0.0.1 --port 6767 --mac 02:00:00:00:00:01
  python scripts/dhcp_client.py request  --server 127.0.0.1 --port 6767 --mac 02:00:00:00:00:01 [--requested-ip 10.0.0.16]
  python scripts/dhcp_client.py renew    --server 127.0.0.1 --port 6767 --mac 02:00:00:00:00:01
  python scripts/dhcp_client.py release  --server 127.0.0.1 --port 6767 --mac 02:00:00:00:00:01
  python scripts/dhcp_client.py full     --server 127.0.0.1 --port 6767 --mac 02:00:00:00:00:02   # DISCOVER+REQUEST 四步握手
"""
from __future__ import annotations

import argparse
import random
import socket
import sys

sys.path.insert(0, ".")
from app import dhcp_codec as codec  # noqa: E402


def exchange(server: str, port: int, packet: bytes, timeout: float = 3.0) -> dict:
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.settimeout(timeout)
    try:
        sock.sendto(packet, (server, port))
        data, addr = sock.recvfrom(2048)
    finally:
        sock.close()
    pkt = codec.decode(data)
    pkt["_from"] = f"{addr[0]}:{addr[1]}"
    return pkt


def main() -> int:
    ap = argparse.ArgumentParser(description="UDP DHCPv4 演练客户端")
    ap.add_argument("action", choices=["discover", "request", "renew", "release", "full"])
    ap.add_argument("--server", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=6767)
    ap.add_argument("--mac", required=True)
    ap.add_argument("--requested-ip", default=None)
    ap.add_argument("--xid", type=lambda x: int(x, 0), default=None)
    args = ap.parse_args()

    mac = codec.normalize_mac(args.mac)
    xid = args.xid or random.randint(1, 0xFFFFFFFF)

    def send(mtype: int, options: dict | None = None, use_xid: int | None = None) -> dict:
        pkt = codec.encode(msg_type=mtype, xid=use_xid or xid, chaddr=mac, options=options or {})
        return exchange(args.server, args.port, pkt)

    if args.action == "discover":
        resp = send(codec.MSG_DISCOVER)
    elif args.action == "request":
        opts = {}
        if args.requested_ip:
            opts[codec.OPT_REQUESTED_IP] = codec.option_ip(codec.OPT_REQUESTED_IP, args.requested_ip)[1]
        resp = send(codec.MSG_REQUEST, opts)
    elif args.action == "renew":
        resp = send(codec.MSG_REQUEST)
    elif args.action == "release":
        resp = send(codec.MSG_RELEASE)
    else:  # full 四步握手
        r1 = send(codec.MSG_DISCOVER, use_xid=xid)
        if r1["msg_type"] == codec.MSG_NAK:
            print("DISCOVER 收到 NAK")
            return 2
        print(f"DISCOVER -> OFFER {r1['yiaddr']} (xid={r1['xid']}, from {r1['_from']})")
        opts = {codec.OPT_REQUESTED_IP: codec.option_ip(codec.OPT_REQUESTED_IP, r1["yiaddr"])[1]}
        resp = send(codec.MSG_REQUEST, opts, use_xid=xid + 1)

    name = resp["msg_name"]
    ttl = codec.read_option_u32(resp["options"], codec.OPT_LEASE_TIME)
    server_id = codec.read_option_ip(resp["options"], codec.OPT_SERVER_ID)
    print(f"{args.action.upper()} -> {name} yiaddr={resp['yiaddr']} lease_time={ttl} "
          f"server_id={server_id} xid={resp['xid']} from={resp['_from']}")
    return 0 if name != "NAK" else 2


if __name__ == "__main__":
    raise SystemExit(main())
