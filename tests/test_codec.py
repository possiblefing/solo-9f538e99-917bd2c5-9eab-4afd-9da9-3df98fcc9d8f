"""DHCP 报文编解码测试。"""
from app import dhcp_codec as codec


def test_roundtrip_full_packet():
    mac = "02:00:00:00:00:01"
    options = {
        codec.OPT_MSG_TYPE: bytes([codec.MSG_DISCOVER]),
        codec.OPT_SERVER_ID: codec.option_ip(codec.OPT_SERVER_ID, "10.0.0.1")[1],
        codec.OPT_LEASE_TIME: codec.option_u32(codec.OPT_LEASE_TIME, 120)[1],
        codec.OPT_REQUESTED_IP: codec.option_ip(codec.OPT_REQUESTED_IP, "10.0.0.16")[1],
    }
    raw = codec.encode(msg_type=codec.MSG_DISCOVER, xid=0xDEADBEEF, chaddr=mac, options=options)
    pkt = codec.decode(raw)
    assert pkt["xid"] == 0xDEADBEEF
    assert pkt["chaddr"] == mac
    assert pkt["msg_type"] == codec.MSG_DISCOVER
    assert pkt["msg_name"] == "DISCOVER"
    assert codec.read_option_ip(pkt["options"], codec.OPT_SERVER_ID) == "10.0.0.1"
    assert codec.read_option_ip(pkt["options"], codec.OPT_REQUESTED_IP) == "10.0.0.16"
    assert codec.read_option_u32(pkt["options"], codec.OPT_LEASE_TIME) == 120
    # BOOTP 头 236 + cookie 4
    assert len(raw) >= 240


def test_nak_packet_roundtrip():
    raw = codec.encode(msg_type=codec.MSG_NAK, xid=7, chaddr="aa:bb:cc:dd:ee:ff")
    pkt = codec.decode(raw)
    assert pkt["msg_type"] == codec.MSG_NAK
    assert pkt["chaddr"] == "aa:bb:cc:dd:ee:ff"


def test_normalize_mac_variants():
    assert codec.normalize_mac("AA-BB-CC-DD-EE-FF") == "aa:bb:cc:dd:ee:ff"
    assert codec.normalize_mac("aabbccddeeff") == "aa:bb:cc:dd:ee:ff"
    assert codec.normalize_mac("02:0:0:0:0:1") == "02:00:00:00:00:01"


def test_bad_packet_rejected():
    import pytest
    with pytest.raises(codec.DhcpDecodeError):
        codec.decode(b"short")
    with pytest.raises(codec.DhcpDecodeError):
        codec.decode(b"x" * 240)


def test_mac_validation():
    import pytest
    for bad in ["nope", "02:00:00:00:01", "gg:00:00:00:00:01"]:
        with pytest.raises(ValueError):
            codec.normalize_mac(bad)
