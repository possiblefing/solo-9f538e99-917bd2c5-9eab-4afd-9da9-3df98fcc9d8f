"""SQLite 持久层：租约表、地址持有表、键值元数据。

每个服务器一个独立 db 文件（docker volume 挂载），彼此不共享文件，
只通过内部 HTTP 同步接口交换数据。
"""
from __future__ import annotations

import sqlite3
import threading
from pathlib import Path

_SCHEMA = """
CREATE TABLE IF NOT EXISTS leases (
    mac        TEXT PRIMARY KEY,
    ip         TEXT NOT NULL,
    expires_at INTEGER NOT NULL,
    server_id  TEXT NOT NULL,
    version    INTEGER NOT NULL DEFAULT 1
);
CREATE INDEX IF NOT EXISTS idx_leases_ip ON leases(ip);

CREATE TABLE IF NOT EXISTS addresses (
    ip       TEXT PRIMARY KEY,
    holder   TEXT NOT NULL,   -- 当前掌握该地址的服务器
    owner    TEXT NOT NULL    -- 初始归属服务器
);

CREATE TABLE IF NOT EXISTS kv (
    k TEXT PRIMARY KEY,
    v TEXT NOT NULL
);
"""


class LeaseStore:
    def __init__(self, db_path: str, server_id: str, pool: list[str], owned: list[str]):
        self.server_id = server_id
        Path(db_path).parent.mkdir(parents=True, exist_ok=True)
        # check_same_thread=False：uvicorn 线程与 asyncio 回调都会访问，访问由 engine 锁串行化
        self._conn = sqlite3.connect(db_path, check_same_thread=False, isolation_level=None)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._lock = threading.RLock()
        with self._lock:
            self._conn.executescript(_SCHEMA)
            self._seed(pool, owned)

    def _seed(self, pool: list[str], owned: list[str]) -> None:
        seeded = self.get_kv("seeded")
        if seeded:
            return
        for ip in pool:
            holder = self.server_id if ip in owned else None
            # 对端初始掌握的地址先以 holder=对端占位，保证池总量可见
            placeholder_owner = self.server_id if ip in owned else _peer_of(self.server_id)
            self._conn.execute(
                "INSERT OR IGNORE INTO addresses(ip, holder, owner) VALUES(?,?,?)",
                (ip, holder or placeholder_owner, placeholder_owner),
            )
        self.set_kv("seeded", "1")

    # ---- kv ----
    def get_kv(self, key: str) -> str | None:
        row = self._conn.execute("SELECT v FROM kv WHERE k=?", (key,)).fetchone()
        return row["v"] if row else None

    def set_kv(self, key: str, value: str) -> None:
        self._conn.execute(
            "INSERT INTO kv(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v",
            (key, value),
        )

    # ---- addresses ----
    def list_addresses(self) -> list[dict]:
        rows = self._conn.execute("SELECT ip, holder, owner FROM addresses ORDER BY ip").fetchall()
        return [dict(r) for r in rows]

    def get_address(self, ip: str) -> dict | None:
        row = self._conn.execute("SELECT ip, holder, owner FROM addresses WHERE ip=?", (ip,)).fetchone()
        return dict(row) if row else None

    def hold_address(self, ip: str, holder: str) -> None:
        self._conn.execute(
            "INSERT INTO addresses(ip, holder, owner) VALUES(?,?,?) "
            "ON CONFLICT(ip) DO UPDATE SET holder=excluded.holder",
            (ip, holder, holder),
        )

    def held_ips(self) -> set[str]:
        rows = self._conn.execute("SELECT ip FROM addresses WHERE holder=?", (self.server_id,)).fetchall()
        return {r["ip"] for r in rows}

    # ---- leases ----
    def get_lease(self, mac: str) -> dict | None:
        row = self._conn.execute("SELECT * FROM leases WHERE mac=?", (mac,)).fetchone()
        return dict(row) if row else None

    def get_lease_by_ip(self, ip: str) -> dict | None:
        row = self._conn.execute("SELECT * FROM leases WHERE ip=?", (ip,)).fetchone()
        return dict(row) if row else None

    def all_leases(self) -> list[dict]:
        rows = self._conn.execute("SELECT * FROM leases ORDER BY mac").fetchall()
        return [dict(r) for r in rows]

    def upsert_lease(self, mac: str, ip: str, expires_at: int, server_id: str, version: int) -> None:
        self._conn.execute(
            "INSERT INTO leases(mac, ip, expires_at, server_id, version) VALUES(?,?,?,?,?) "
            "ON CONFLICT(mac) DO UPDATE SET ip=excluded.ip, expires_at=excluded.expires_at, "
            "server_id=excluded.server_id, version=excluded.version",
            (mac, ip, expires_at, server_id, version),
        )

    def delete_lease(self, mac: str) -> None:
        self._conn.execute("DELETE FROM leases WHERE mac=?", (mac,))

    def lock(self):
        return self._lock

    def close(self) -> None:
        self._conn.close()


def _peer_of(server_id: str) -> str:
    return "B" if server_id == "A" else "A"
