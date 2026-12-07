"""UDP 四步握手小工具，供场景脚本和测试复用（仅标准库 + 项目 codec）。"""
from __future__ import annotations

import random
import socket

from app import dhcp_codec as codec


def _send(server: tuple[str, int], packet: bytes, timeout: float = 3.0) -> dict:
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.settimeout(timeout)
    try:
        sock.sendto(packet, server)
        data, _ = sock.recvfrom(2048)
    finally:
        sock.close()
    return codec.decode(data)


def full_handshake(server: tuple[str, int], mac: str) -> tuple[str, str]:
    """DISCOVER->OFFER, REQUEST->ACK，返回 (offer_ip, ack_ip)；NAK 时返回 ('NAK','NAK')。"""
    xid = random.randint(1, 0xFFFFFFFF)
    mac = codec.normalize_mac(mac)
    offer = _send(server, codec.encode(msg_type=codec.MSG_DISCOVER, xid=xid, chaddr=mac))
    if offer["msg_type"] == codec.MSG_NAK:
        return "NAK", "NAK"
    opts = {codec.OPT_REQUESTED_IP: codec.option_ip(codec.OPT_REQUESTED_IP, offer["yiaddr"])[1]}
    ack = _send(server, codec.encode(msg_type=codec.MSG_REQUEST, xid=xid + 1,
                                     chaddr=mac, options=opts))
    if ack["msg_type"] == codec.MSG_NAK:
        return offer["yiaddr"], "NAK"
    return offer["yiaddr"], ack["yiaddr"]


def renew(server: tuple[str, int], mac: str) -> dict:
    mac = codec.normalize_mac(mac)
    return _send(server, codec.encode(msg_type=codec.MSG_REQUEST,
                                      xid=random.randint(1, 0xFFFFFFFF), chaddr=mac))


def release(server: tuple[str, int], mac: str) -> dict:
    mac = codec.normalize_mac(mac)
    return _send(server, codec.encode(msg_type=codec.MSG_RELEASE,
                                      xid=random.randint(1, 0xFFFFFFFF), chaddr=mac))
