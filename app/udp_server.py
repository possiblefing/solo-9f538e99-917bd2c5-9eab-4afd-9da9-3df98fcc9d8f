"""真实 UDP socket 上的 DHCPv4 风格服务端（asyncio datagram endpoint）。"""
from __future__ import annotations

import asyncio
import random

from . import config, dhcp_codec as codec
from .engine import Engine


class DhcpUdpProtocol(asyncio.DatagramProtocol):
    def __init__(self, engine: Engine):
        self.engine = engine
        self.transport: asyncio.DatagramTransport | None = None

    def connection_made(self, transport: asyncio.DatagramTransport) -> None:
        self.transport = transport
        self.engine.log("UDP", f"DHCP UDP 服务监听 :{config.UDP_PORT}")

    def datagram_received(self, data: bytes, addr: tuple[str, int]) -> None:
        try:
            pkt = codec.decode(data)
        except codec.DhcpDecodeError as exc:
            self.engine.log("UDP_BAD", f"丢弃坏报文: {exc}")
            return
        asyncio.create_task(self._handle(pkt, addr))

    async def _handle(self, pkt: dict, addr: tuple[str, int]) -> None:
        mtype = pkt["msg_type"]
        mac = pkt["chaddr"]
        xid = pkt["xid"]
        opts = pkt["options"]
        try:
            if mtype == codec.MSG_DISCOVER:
                result = await self.engine.discover(mac)
                if not result["ok"]:
                    self._send_nak(xid, mac, addr, result["reason_text"])
                    return
                self._send_offer_or_ack(codec.MSG_OFFER, xid, mac, result, addr)
            elif mtype == codec.MSG_REQUEST:
                wanted = codec.read_option_ip(opts, codec.OPT_REQUESTED_IP)
                result = await self.engine.request(mac, wanted)
                if not result["ok"]:
                    self._send_nak(xid, mac, addr, result["reason_text"])
                    return
                self._send_offer_or_ack(codec.MSG_ACK, xid, mac, result, addr)
            elif mtype == codec.MSG_RELEASE:
                result = await self.engine.release(mac)
                # 演练简化：RELEASE 也回 ACK，便于客户端确认（RFC 里服务器不回应）
                lease = self.engine.store.get_lease(mac)
                if lease is None and result.get("released"):
                    # 已删除，构造一个仅用于回包的 ACK
                    result = {"ok": True, "ip": result["released"],
                              "expires_at": self.engine.clock.now(), "lease_ttl": 0}
                    self._send_offer_or_ack(codec.MSG_ACK, xid, mac, result, addr)
            else:
                self.engine.log("UDP", f"暂不支持的消息类型 {pkt['msg_name']}，忽略")
        except Exception as exc:  # noqa: BLE001 - 演练平台不能让单包打挂进程
            self.engine.log("UDP_ERR", f"处理 {mac} 报文异常: {exc!r}")

    def _send_offer_or_ack(self, mtype: int, xid: int, mac: str, result: dict,
                           addr: tuple[str, int]) -> None:
        options = {
            codec.OPT_SERVER_ID: codec.option_ip(codec.OPT_SERVER_ID, config.SERVER_IP)[1],
            codec.OPT_LEASE_TIME: codec.option_u32(codec.OPT_LEASE_TIME, result["lease_ttl"])[1],
        }
        pkt = codec.encode(
            msg_type=mtype, xid=xid, chaddr=mac,
            yiaddr=result["ip"], siaddr=config.SERVER_IP, options=options,
        )
        assert self.transport is not None
        self.transport.sendto(pkt, addr)
        self.engine.log("UDP_TX", f"-> {addr[0]}:{addr[1]} {codec.MSG_NAMES[mtype]} {result['ip']} (xid={xid})")

    def _send_nak(self, xid: int, mac: str, addr: tuple[str, int], reason: str | None) -> None:
        pkt = codec.encode(
            msg_type=codec.MSG_NAK, xid=xid, chaddr=mac,
            siaddr=config.SERVER_IP,
            options={codec.OPT_SERVER_ID: codec.option_ip(codec.OPT_SERVER_ID, config.SERVER_IP)[1]},
        )
        assert self.transport is not None
        self.transport.sendto(pkt, addr)
        self.engine.log("UDP_TX", f"-> {addr[0]}:{addr[1]} NAK (xid={xid}) {reason or ''}")


async def start_udp_server(engine: Engine) -> tuple[asyncio.DatagramTransport, DhcpUdpProtocol]:
    loop = asyncio.get_running_loop()
    transport, protocol = await loop.create_datagram_endpoint(
        lambda: DhcpUdpProtocol(engine),
        local_addr=("0.0.0.0", config.UDP_PORT),
    )
    return transport, protocol


def new_xid() -> int:
    return random.randint(1, 0xFFFFFFFF)
