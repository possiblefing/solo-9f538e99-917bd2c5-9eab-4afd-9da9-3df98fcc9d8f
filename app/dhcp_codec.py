"""简化的 DHCPv4 报文编解码（RFC 2131/2132 风格，走真实 UDP socket）。

BOOTP 头部（236 字节） + magic cookie（4 字节） + options（TLV）。
演练只实现 DISCOVER/OFFER/REQUEST/ACK/NAK/RELEASE 六类消息，
选项仅携带 msg-type(53)、server-id(54)、lease-time(51)、requested-ip(50)。
"""
from __future__ import annotations

import struct

MAGIC_COOKIE = 0x63825363

MSG_DISCOVER = 1
MSG_OFFER = 2
MSG_REQUEST = 3
MSG_DECLINE = 4
MSG_ACK = 5
MSG_NAK = 6
MSG_RELEASE = 7

MSG_NAMES = {
    MSG_DISCOVER: "DISCOVER",
    MSG_OFFER: "OFFER",
    MSG_REQUEST: "REQUEST",
    MSG_DECLINE: "DECLINE",
    MSG_ACK: "ACK",
    MSG_NAK: "NAK",
    MSG_RELEASE: "RELEASE",
}
MSG_CODES = {v: k for k, v in MSG_NAMES.items()}

OPT_PAD = 0
OPT_SUBNET_MASK = 1
OPT_ROUTER = 3
OPT_REQUESTED_IP = 50
OPT_LEASE_TIME = 51
OPT_MSG_TYPE = 53
OPT_SERVER_ID = 54
OPT_END = 255


class DhcpDecodeError(ValueError):
    pass


def _pack_ip(ip: str) -> bytes:
    parts = ip.split(".")
    if len(parts) != 4:
        raise ValueError(f"非法 IPv4: {ip}")
    raw = bytes(int(p) for p in parts)
    if any(b > 255 for b in raw):
        raise ValueError(f"非法 IPv4: {ip}")
    return raw


def _unpack_ip(raw: bytes) -> str:
    return ".".join(str(b) for b in raw)


def normalize_mac(mac: str) -> str:
    """接受 aa:bb:.. 或 aabb.. 形式，统一为冒号小写格式。"""
    cleaned = mac.strip().lower().replace("-", ":").replace(".", ":")
    octets = [p for p in cleaned.split(":") if p]
    if len(octets) == 1 and len(octets[0]) == 12:
        hexstr = octets[0]
        octets = [hexstr[i:i + 2] for i in range(0, 12, 2)]
    if len(octets) != 6:
        raise ValueError("MAC 必须是 6 段，如 02:00:00:00:00:01")
    out = []
    for o in octets:
        if len(o) > 2:
            raise ValueError(f"非法 MAC 段: {o}")
        out.append(f"{int(o, 16):02x}")
    return ":".join(out)


def encode(
    *,
    msg_type: int,
    xid: int,
    chaddr: str,
    yiaddr: str = "0.0.0.0",
    siaddr: str = "0.0.0.0",
    options: dict[int, bytes] | None = None,
) -> bytes:
    mac = bytes(int(p, 16) for p in chaddr.split(":"))
    if len(mac) != 6:
        raise ValueError("chaddr 必须是 6 字节 MAC")
    # 不用 struct 一次性打包，避免原生对齐填充；BOOTP 头部必须恰好 236 字节
    header = b"".join([
        bytes([1, 1, 6, 0]),                                   # op/htype/hlen/hops
        struct.pack("!I", xid & 0xFFFFFFFF),                   # xid
        struct.pack("!H", 0),                                  # secs
        struct.pack("!H", 0),                                  # flags
        b"\x00\x00\x00\x00",                                   # ciaddr
        _pack_ip(yiaddr),                                      # yiaddr
        _pack_ip(siaddr),                                      # siaddr
        b"\x00\x00\x00\x00",                                   # giaddr
        mac.ljust(16, b"\x00"),                                # chaddr
        b"\x00" * 64,                                          # sname
        b"\x00" * 128,                                         # file
    ])
    # BOOTP 固定头到 file 结束恰好 236 字节，其后紧跟 DHCP magic cookie 与 options
    assert len(header) == 236, len(header)
    body = header + struct.pack("!I", MAGIC_COOKIE)
    opts = dict(options or {})
    opts[OPT_MSG_TYPE] = bytes([msg_type])
    for code, val in opts.items():
        if code == OPT_PAD or code == OPT_END:
            continue
        if len(val) > 255:
            raise ValueError("选项值超长")
        body += bytes([code, len(val)]) + val
    body += bytes([OPT_END])
    return body


def decode(packet: bytes) -> dict:
    if len(packet) < 240:
        raise DhcpDecodeError(f"报文过短: {len(packet)} 字节")
    # 固定字段偏移：op..flags=0..11, ciaddr=12, yiaddr=16, siaddr=20, giaddr=24, chaddr=28
    op, htype, hlen, hops = packet[0], packet[1], packet[2], packet[3]
    xid = struct.unpack("!I", packet[4:8])[0]
    ciaddr_i = struct.unpack("!I", packet[12:16])[0]
    yiaddr_i = struct.unpack("!I", packet[16:20])[0]
    siaddr_i = struct.unpack("!I", packet[20:24])[0]
    giaddr_i = struct.unpack("!I", packet[24:28])[0]
    chaddr_raw = packet[28:34]  # chaddr 字段从偏移 28 开始，取前 6 字节硬件地址
    _ = (htype, hlen, hops)  # 演练不使用，保留解析以备扩展
    if struct.unpack("!I", packet[236:240])[0] != MAGIC_COOKIE:
        raise DhcpDecodeError("magic cookie 不匹配")
    chaddr = ":".join(f"{b:02x}" for b in chaddr_raw[:6])
    options: dict[int, bytes] = {}
    i = 240
    while i < len(packet):
        code = packet[i]
        if code == OPT_END:
            break
        if code == OPT_PAD:
            i += 1
            continue
        if i + 1 >= len(packet):
            raise DhcpDecodeError("选项截断")
        length = packet[i + 1]
        start = i + 2
        if start + length > len(packet):
            raise DhcpDecodeError("选项长度越界")
        options[code] = packet[start:start + length]
        i = start + length
    if OPT_MSG_TYPE not in options or len(options[OPT_MSG_TYPE]) != 1:
        raise DhcpDecodeError("缺少 msg-type 选项(53)")
    msg_type = options[OPT_MSG_TYPE][0]
    return {
        "op": op,
        "xid": xid,
        "chaddr": chaddr,
        "ciaddr": _unpack_ip(struct.pack("!I", ciaddr_i)),
        "yiaddr": _unpack_ip(struct.pack("!I", yiaddr_i)),
        "siaddr": _unpack_ip(struct.pack("!I", siaddr_i)),
        "msg_type": msg_type,
        "msg_name": MSG_NAMES.get(msg_type, f"UNKNOWN({msg_type})"),
        "options": options,
    }


def option_ip(code: int, ip: str) -> tuple[int, bytes]:
    return code, _pack_ip(ip)


def option_u32(code: int, value: int) -> tuple[int, bytes]:
    return code, struct.pack("!I", value)


def read_option_ip(options: dict[int, bytes], code: int) -> str | None:
    raw = options.get(code)
    return _unpack_ip(raw) if raw and len(raw) == 4 else None


def read_option_u32(options: dict[int, bytes], code: int) -> int | None:
    raw = options.get(code)
    return struct.unpack("!I", raw)[0] if raw and len(raw) == 4 else None
