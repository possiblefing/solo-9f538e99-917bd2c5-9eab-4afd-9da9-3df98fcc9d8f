"""FastAPI 入口：控制台 API（/docs 选服务器）+ UDP DHCP 服务 + 内部同步接口。"""
from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse, JSONResponse
from pydantic import BaseModel, Field

from . import config, dhcp_codec as codec
from .clock import SimClock
from .engine import REASONS, Engine
from .storage import LeaseStore
from .sync_client import SyncClient
from .udp_server import start_udp_server

store = LeaseStore(config.DB_PATH, config.SERVER_ID, config.POOL, config.OWNED)
clock = SimClock()
sync_client = SyncClient(config.PEER_API)
engine = Engine(store, clock, sync_client)


class AcquireReq(BaseModel):
    mac: str = Field(..., examples=["02:00:00:00:00:01"], description="终端 MAC")
    requested_ip: str | None = Field(None, examples=["10.0.0.16"], description="可选：指定想申请的 IP")


class MacReq(BaseModel):
    mac: str = Field(..., examples=["02:00:00:00:00:01"])


class LinkReq(BaseModel):
    online: bool


class AdvanceReq(BaseModel):
    seconds: int = Field(..., ge=0, examples=[200])


class BorrowReq(BaseModel):
    server_id: str
    wanted_ip: str | None = None


class ReturnReq(BaseModel):
    ip: str
    server_id: str


class ReconcileReq(BaseModel):
    server_id: str
    leases: list[dict] = []
    addresses: list[dict] = []
    tombstones: list[dict] = []


_bg_tasks: set[asyncio.Task] = set()


async def _periodic_reconcile() -> None:
    """每 5 秒模拟心跳：联通时自动对账，保证重连后最终一致。"""
    while True:
        await asyncio.sleep(5)
        if engine.link_online():
            try:
                await engine.reconcile()
            except Exception as exc:  # noqa: BLE001
                engine.log("RECONCILE_FAIL", str(exc))


@asynccontextmanager
async def lifespan(app: FastAPI):
    transport, _protocol = await start_udp_server(engine)
    task = asyncio.create_task(_periodic_reconcile())
    _bg_tasks.add(task)
    engine.log("BOOT", f"服务器 {config.SERVER_ID} 启动，初始持有 {sorted(store.held_ips())}")
    try:
        yield
    finally:
        task.cancel()
        transport.close()
        store.close()


app = FastAPI(
    title=f"DHCPv4 断链演练 - 服务器 {config.SERVER_ID}",
    description="两台 DHCPv4 服务器共享地址池、SQLite 独立记租约；可断开/恢复同步链路、推进模拟时钟。",
    version="1.0",
    lifespan=lifespan,
)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])


def _check_link() -> None:
    if not engine.link_online():
        raise HTTPException(status_code=503, detail="同步链路当前断开（仅内部同步接口受限，DHCP 领址仍可用）")


# ---------------- 控制台业务接口 ----------------
@app.get("/", include_in_schema=False)
async def root() -> HTMLResponse:
    peer = config.PEER_DOCS_URL
    return HTMLResponse(f"""
    <html><head><meta charset="utf-8"><title>DHCPv4 断链演练 - {config.SERVER_ID}</title>
    <style>body{{font-family:system-ui,sans-serif;margin:2rem}} code{{background:#f3f3f3;padding:2px 6px}}</style></head>
    <body>
    <h1>DHCPv4 双服务器断链演练（当前：服务器 {config.SERVER_ID}）</h1>
    <ul>
      <li><a href="/docs">本服务器（{config.SERVER_ID}）Swagger 控制台 /docs</a></li>
      <li><a href="{peer}">切换到对端服务器控制台</a></li>
      <li><a href="/status">查看本端地址池与租约 /status</a></li>
    </ul>
    <p>真实领址走 UDP 端口 <code>{config.UDP_PORT}</code>，可用
       <code>python scripts/dhcp_client.py discover --server host --port {config.UDP_PORT} --mac 02:00:00:00:00:01</code> 实跑。</p>
    </body></html>""")


@app.get("/health", tags=["观测"])
async def health() -> dict:
    snap = engine.pool_snapshot()
    return {"server_id": config.SERVER_ID, "sim_now": clock.now(),
            "link_online": engine.link_online(),
            "available_count": len(snap["available"]),
            "active_lease_count": sum(1 for l in snap["leases"] if l["active"])}


@app.get("/status", tags=["观测"])
async def status() -> dict:
    snap = engine.pool_snapshot()
    snap["link_online"] = engine.link_online()
    snap["peer_id"] = engine.peer_id
    snap["reasons"] = REASONS
    snap["events"] = engine.events()
    return snap


@app.post("/dhcp/discover", tags=["DHCP 控制台（与 UDP 同一状态机）"])
async def http_discover(req: AcquireReq) -> dict:
    try:
        mac = codec.normalize_mac(req.mac)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc))
    result = await engine.discover(mac)
    return {"server_id": config.SERVER_ID, **result}


@app.post("/dhcp/request", tags=["DHCP 控制台（与 UDP 同一状态机）"])
async def http_request(req: AcquireReq) -> dict:
    try:
        mac = codec.normalize_mac(req.mac)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc))
    result = await engine.request(mac, req.requested_ip)
    return {"server_id": config.SERVER_ID, **result}


@app.post("/dhcp/renew", tags=["DHCP 控制台（与 UDP 同一状态机）"])
async def http_renew(req: MacReq) -> dict:
    try:
        mac = codec.normalize_mac(req.mac)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc))
    result = await engine.renew(mac)
    return {"server_id": config.SERVER_ID, **result}


@app.post("/dhcp/release", tags=["DHCP 控制台（与 UDP 同一状态机）"])
async def http_release(req: MacReq) -> dict:
    try:
        mac = codec.normalize_mac(req.mac)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc))
    return {"server_id": config.SERVER_ID, **(await engine.release(mac))}


@app.get("/dhcp/lease/{mac}", tags=["DHCP 控制台（与 UDP 同一状态机）"])
async def get_lease(mac: str) -> dict:
    try:
        mac = codec.normalize_mac(mac)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc))
    lease = store.get_lease(mac)
    tombstone = store.get_tombstone(mac)
    return {
        "mac": mac,
        "lease": {**lease, "active": engine._is_active(lease)} if lease else None,  # noqa: SLF001
        "tombstone": tombstone,
    }


# ---------------- 演练控制 ----------------
@app.post("/control/link", tags=["演练控制"])
async def control_link(req: LinkReq) -> dict:
    return await engine.set_link(req.online)


@app.post("/control/advance", tags=["演练控制"])
async def control_advance(req: AdvanceReq) -> dict:
    now = clock.advance(req.seconds)
    engine.log("CLOCK", f"模拟时钟前进 {req.seconds}s -> {now}")
    # 推进后顺手清理过期视图（不删记录，过期记录保留以便审计；状态由 expires_at 判定）
    return {"sim_now": now, "expired_leases": [
        l["mac"] for l in store.all_leases() if not engine._is_active(l)  # noqa: SLF001
    ]}


@app.post("/control/reconcile", tags=["演练控制"])
async def control_reconcile() -> dict:
    _check_link()
    return await engine.reconcile()


@app.get("/control/events", tags=["演练控制"])
async def control_events(limit: int = 30) -> dict:
    return {"events": engine.events(limit)}


# ---------------- 内部同步接口（断链时 503） ----------------
@app.post("/internal/borrow", include_in_schema=False)
async def internal_borrow(req: BorrowReq) -> dict:
    _check_link()
    return engine.internal_borrow(req.server_id, req.wanted_ip)


@app.post("/internal/return", include_in_schema=False)
async def internal_return(req: ReturnReq) -> JSONResponse:
    _check_link()
    return JSONResponse(engine.internal_return(req.ip, req.server_id))


@app.post("/internal/reconcile", include_in_schema=False)
async def internal_reconcile(req: ReconcileReq) -> dict:
    _check_link()
    return engine.internal_reconcile(req.leases, req.addresses, req.tombstones)
