"""运行期配置，全部来自环境变量，docker-compose 注入。"""
from __future__ import annotations

import os


def _int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    return int(raw) if raw not in (None, "") else default


#: 本服务器标识（A / B）
SERVER_ID: str = os.environ.get("SERVER_ID", "A")

#: 共享地址池（演练前预置，两端配置一致）
POOL: list[str] = os.environ.get(
    "POOL", "10.0.0.11,10.0.0.12,10.0.0.13,10.0.0.14,10.0.0.15,10.0.0.16,10.0.0.17,10.0.0.18,10.0.0.19,10.0.0.20"
).split(",")

#: 本端初始掌握的地址（地址池的一半）
OWNED: list[str] = os.environ.get(
    "OWNED",
    "10.0.0.11,10.0.0.12,10.0.0.13,10.0.0.14,10.0.0.15"
    if SERVER_ID == "A"
    else "10.0.0.16,10.0.0.17,10.0.0.18,10.0.0.19,10.0.0.20",
).split(",")

#: 租约默认时长（模拟秒）
LEASE_TTL: int = _int("LEASE_TTL", 120)

#: UDP（DHCPv4 风格）监听端口
UDP_PORT: int = _int("UDP_PORT", 6767)

#: 对端内部同步 API 地址（docker 网络内的服务名）
PEER_API: str = os.environ.get("PEER_API", "http://server-b:8000")

#: SQLite 数据库文件
DB_PATH: str = os.environ.get("DB_PATH", f"/data/dhcp-{SERVER_ID.lower()}.db")

#: 对端在 DHCP 报文 server-id 选项中使用的地址
SERVER_IP: str = os.environ.get("SERVER_IP", f"10.0.0.1" if SERVER_ID == "A" else "10.0.0.2")

#: 根页面跳转用的对端浏览器入口（docker-compose 里映射到宿主的端口）
PEER_DOCS_URL: str = os.environ.get("PEER_DOCS_URL", "/peer-docs/")
