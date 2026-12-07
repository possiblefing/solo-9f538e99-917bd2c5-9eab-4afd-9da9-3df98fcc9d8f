# DHCPv4 双服务器断链演练平台

模拟「装机网两台 DHCPv4 服务器同步链路中断、两侧仍要接新设备」的本地演练环境。
两台服务器共享一个小地址池、各自用独立 SQLite 记租约；通过 FastAPI 控制台选服务器、
经真实 UDP 收发 DHCPv4 风格报文完成领址/续租，并可断开/恢复同步链路、推进模拟时钟。

## 1. 架构与实现

```
                         ┌─────────────────────── portal (nginx, :9000)
                         │   /a/docs -> server-a   /b/docs -> server-b
   浏览器 /docs 选服务器 ─┘
 ┌──────────────────────────────┐        内部 HTTP 同步（借址/对账，可断开）
 │ server-a                     │◄──────────────────────────────────►┌──────────────┐
 │  FastAPI 控制台  :8000       │                                     │ server-b     │
 │  UDP DHCP 服务  :6767/udp    │        真实 UDP DHCPv4 报文          │ 同左 :6767   │
 │  SQLite /data/dhcp-a.db      │ ◄──────── 新设备/客户端 ─────────►  │ 独立 db      │
 └──────────────────────────────┘                                     └──────────────┘
```

### 模块

| 文件 | 职责 |
| --- | --- |
| `app/dhcp_codec.py` | RFC 2131/2132 风格 BOOTP/DHCP 二进制报文编解码（236 字节定长头 + magic cookie + TLV options），支持 DISCOVER/OFFER/REQUEST/ACK/NAK/RELEASE |
| `app/udp_server.py` | asyncio datagram endpoint，真实 UDP socket 收发包，复用与 HTTP 完全相同的引擎状态机 |
| `app/engine.py` | 核心状态机：领址、续租、释放、借址、断联发放、重连对账、split-brain 仲裁、事件日志 |
| `app/storage.py` | SQLite 持久层：`leases`（租约，含 version）、`addresses`（owner/holder 持有关系）、`kv`（链路开关等） |
| `app/clock.py` | 模拟时钟，默认冻结，只随 `/control/advance` 推进 |
| `app/sync_client.py` | 对端内部 HTTP 客户端，断链/不可达统一抛 `SyncUnavailable` |
| `app/main.py` | FastAPI：控制台 API、演练控制 API、内部同步接口（断链时返回 503） |
| `scripts/dhcp_client.py` | 纯标准库 UDP 客户端，可手工实跑四类消息 |
| `scripts/run_scenario.py` | 端到端场景脚本（HTTP 控制 + 真实 UDP 握手） |
| `tests/` | 21 项测试：报文编解码 5 + 引擎双机一致性 9 + 真实双进程 UDP 端到端 7 |

### 地址池与一致性规则

- 共享池 10 个地址 `10.0.0.11–10.0.0.20`，初始 A/B 各持 5 个（`OWNED` 环境变量可改）。
- **联通借址**：本端持有地址全部占用时，向对端 `POST /internal/borrow` 借一个空闲地址，
  地址 holder 改为本端；被借地址在对端立即从可发集合消失。
- **断联发放**：链路开关断开后内部接口直接 503，每侧只能发 `holder=本端` 的地址；
  两侧初始地址不重叠，因此同一地址在断联期至多一份有效租约。本端耗尽时返回 NAK，
  原因码 `POOL_EXHAUSTED`（附中文说明）。
- **重连对账**：恢复链路时（及此后每 5 秒心跳）双向全量对账——
  租约按 `version` 归并（续租单调递增），释放用 tombstone 标记同步删除；
  若检测到同一 IP 存在两份不同 MAC 的有效租约（split-brain），保留高版本并记录事件。
- **借址保护**：已借出且存在有效租约的地址，其 holder 不会被周期性对账的旧视图抢回。
- **过期重发**：模拟时钟推进超过 TTL（默认 120 模拟秒）后租约标为过期，
  地址立即回到可发集合，可重新发放给新终端；过期记录保留在库中便于审计。
- **任一侧续租**：重连对账后，断联期间在对端确认的租约在本侧同样可见、可续租。

### 主要 API（两侧各一份，见 `/docs`）

- 观测：`GET /status`（可发地址、全量地址/租约、失败原因字典、事件日志）、`GET /health`
- DHCP（与 UDP 同一状态机，便于无 socket 环境演练）：`/dhcp/discover|request|renew|release`
- 控制：`POST /control/link`（断/连同步链路）、`POST /control/advance`（推进模拟时钟）、
  `POST /control/reconcile`、`GET /control/events`
- 内部（不出现在 docs，断链时 503）：`/internal/borrow|return|reconcile`

## 2. 启动方式

### 方式一：Docker Compose（推荐，交付要求）

```bash
docker compose up --build
```

| 入口 | 地址 |
| --- | --- |
| 统一门户（在两台 /docs 间切换） | http://localhost:9000/a/docs 、 http://localhost:9000/b/docs |
| 服务器 A 控制台 | http://localhost:9101/docs |
| 服务器 B 控制台 | http://localhost:9102/docs |
| A 的 UDP 端口 | 宿主 `6767/udp` -> 容器 `6767` |
| B 的 UDP 端口 | 宿主 `6768/udp` -> 容器 `6767` |

两个 SQLite 库分别保存在命名卷 `data-a`、`data-b` 中，互不共享文件。

### 方式二：本机直接运行（无 Docker 时）

```bash
pip install -r requirements.txt
bash scripts/run_local.sh          # A: HTTP 9101/UDP 6767，B: HTTP 9102/UDP 6768
python scripts/run_scenario.py     # 另开终端跑端到端场景
```

### 手工 UDP 实跑

```bash
python scripts/dhcp_client.py full    --server 127.0.0.1 --port 6767 --mac 02:00:00:00:00:01
python scripts/dhcp_client.py renew   --server 127.0.0.1 --port 6767 --mac 02:00:00:00:00:01
python scripts/dhcp_client.py release --server 127.0.0.1 --port 6767 --mac 02:00:00:00:00:01
# 收到 NAK 时进程退出码为 2
```

## 3. 实测记录（本机，2026-12-07）

环境无 Docker，采用方式二实测；测试共 **21 项全部通过**
（`pytest tests/`：编解码 5、引擎一致性 9、真实双 uvicorn 进程 + 真实 UDP 端到端 7）。

关键场景（`scripts/run_scenario.py` 实测输出摘要）：

1. **联通借址（真实 UDP 四步握手）**：A 发完自有 5 个地址（.11–.15）后，
   第 6 台设备 DISCOVER 经 UDP 从 B 借到 `.16`，OFFER/ACK 一致；B 可发集合立即减 1。
2. **断联各自发放**：`/control/link {"online":false}` 后，A 再领址收到
   `NAK POOL_EXHAUSTED「本端持有地址已全部分配，且同步链路断开，无法向对端借址」`；
   B 继续独立发完剩余 4 个地址后同样 NAK，两侧发放 IP 集合互不相交。
3. **模拟时钟推进 200s（TTL=120）**：两侧全部租约变过期，地址回到可发集合并成功重新发放。
4. **重连对账 + 跨侧续租**：恢复链路后两侧租约均合并为 10 条；断联期间 B 侧发放的租约，
   重连后在 A 侧 HTTP 续租与 UDP REQUEST 续租均成功返回 ACK。
5. **单有效租约校验**：全量扫描有效租约 IP，无重复地址。
6. **真实 UDP NAK**：填满 B 后对其 UDP 发 DISCOVER，收到二进制 NAK 报文，客户端退出码 2。
7. **借址保护回归**：修复了周期性全量对账会把借出地址 holder 抢回出借方的缺陷，
   新增回归测试 `test_borrowed_address_not_revoked_by_periodic_reconcile`。

## 4. 待补项 / 已知简化

- **DHCP 报文是 RFC 子集**：只实现 6 类消息与 4 个选项（50/51/53/54），
  未实现广播标志、DHCPDECLINE/INFORM、option 82、FQDN 等；RELEASE 按演练需要回 ACK（RFC 规定不回应）。
- **时钟为单侧独立模拟时钟**：两侧时钟需分别 advance，未做 NTP 式时钟同步或漂移模拟。
- **split-brain 仲裁策略简单**：同 IP 冲突按 version 取高、再按 MAC 字典序兜底，
  未实现 RFC 2131 的冲突探测（免费 ARP/DECLINE 闭环）。
- **借址不自动归还**：地址随 holder 转移，释放租约后 holder 不变；
  已有 `/internal/return` 接口但未编排自动回收策略。
- **无鉴权**：控制台与内部接口默认信任网络，生产化需加认证与网络隔离。
- **持久化与并发**：SQLite 单文件 + 进程内 asyncio 锁，仅适用单机演练，未压测高并发。
- Compose 文件因当前环境无 Docker 仅做了人工结构核对，未在本机实际 `docker compose up`。
