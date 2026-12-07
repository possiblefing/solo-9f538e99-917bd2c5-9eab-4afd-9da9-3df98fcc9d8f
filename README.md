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
| `app/engine.py` | 核心状态机：领址、续租、释放（持久化 tombstone）、借址、断联发放、重连对账、split-brain 仲裁、事件日志 |
| `app/storage.py` | SQLite 持久层：`leases`（租约，含 version）、`tombstones`（释放标记）、`addresses`（owner/holder 持有关系）、`kv`（链路开关等） |
| `app/clock.py` | 模拟时钟，默认冻结，只随 `/control/advance` 推进 |
| `app/sync_client.py` | 对端内部 HTTP 客户端，断链/不可达统一抛 `SyncUnavailable` |
| `app/main.py` | FastAPI：控制台 API、演练控制 API、内部同步接口（断链时返回 503） |
| `scripts/dhcp_client.py` | 纯标准库 UDP 客户端，可手工实跑四类消息 |
| `scripts/run_scenario.py` | 端到端场景脚本（HTTP 控制 + 真实 UDP 握手，含断联释放/重领/迟到快照演示） |
| `tests/` | 33 项测试：报文编解码 5 + 引擎双机一致性 18 + 真实双进程 UDP 端到端 10 |

### 地址池与一致性规则

- 共享池 10 个地址 `10.0.0.11–10.0.0.20`，初始 A/B 各持 5 个（`OWNED` 环境变量可改）。
- **联通借址**：本端持有地址全部占用时，向对端 `POST /internal/borrow` 借一个空闲地址，
  地址 holder 改为本端；被借地址在对端立即从可发集合消失。
- **断联发放**：链路开关断开后内部接口直接 503，每侧只能发 `holder=本端` 的地址；
  两侧初始地址不重叠，因此同一地址在断联期至多一份有效租约。本端耗尽时返回 NAK，
  原因码 `POOL_EXHAUSTED`（附中文说明）。
- **释放即落 tombstone**：释放不是裸删行，而是在同一 SQLite 事务里写入持久化释放标记
  （`tombstones` 表，version=被释租约版本+1）并删除租约。断联时本地落盘即回 ACK，
  本端持有的地址随即可重新发放；联通时在现有同步超时内把 tombstone 推给对端，
  超时/失败仍按本地释放成功处理，差额由对账补齐。tombstone 随 SQLite 卷保存，
  释放端即使在断联时重启，重连对账后两台都查不到该租约，续租返回 `NAK_RELEASED`。
- **重连对账**：恢复链路时（及此后每 5 秒心跳）双向全量对账——
  先归并 tombstone（高版本胜、平手算释放赢）并清杀被覆盖的租约，再按 `version` 归并租约；
  释放前生成的旧快照即使晚到，其中的租约也会被本端 tombstone 挡下，不会复活、
  更不会盖掉终端释放后重领的新租约（新租约版本 = max(旧租约, tombstone) + 1，必然更高）；
  若检测到同一 IP 存在两份不同 MAC 的有效租约（split-brain），保留高版本，
  被裁掉的租约同样转 tombstone，防止对端下次对账把它推回来。
- **借址保护**：已借出且存在有效租约的地址，其 holder 不会被周期性对账的旧视图抢回。
- **过期重发**：模拟时钟推进超过 TTL（默认 120 模拟秒）后租约标为过期，
  地址立即回到可发集合，可重新发放给新终端；过期记录保留在库中便于审计。
- **任一侧续租**：重连对账后，断联期间在对端确认的租约在本侧同样可见、可续租。

### 主要 API（两侧各一份，见 `/docs`）

- 观测：`GET /status`（可发地址、全量地址/租约、**tombstones 释放标记**、失败原因字典、事件日志）、`GET /health`
- DHCP（与 UDP 同一状态机，便于无 socket 环境演练）：`/dhcp/discover|request|renew|release`，
  `GET /dhcp/lease/{mac}`（租约 + tombstone 一并返回，便于核对释放结果）
- 控制：`POST /control/link`（断/连同步链路）、`POST /control/advance`（推进模拟时钟）、
  `POST /control/reconcile`、`GET /control/events`
- 内部（不出现在 docs，断链时 503）：`/internal/borrow|return|reconcile`
  （reconcile 报文与响应均携带 `leases` + `tombstones` + `addresses` 全量视图）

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

## 3. 释放与对账修复（本次交付）

### 问题现象

两台服务器经同步持有同一笔租约。同步链路断开后终端在其中一台释放并收到 ACK；
重连对账时，对端仍保存的释放前副本随全量快照回流，**旧租约重新生效**——
若终端释放后已在释放端重新领到新地址，旧租约（版本更高）甚至**盖掉新租约**，
并在 split-brain 仲裁中把旧地址的现任占用者踢掉，造成地址冲突。

### 根因

1. 释放是裸 `DELETE`，断联时不留任何持久化痕迹；重连后对端把旧副本当“新租约”推回。
2. 释放后重新领址版本从 1 重新计数，对端释放前副本版本更高，按 version 归并时新租约被覆盖。
3. 释放通知（内联 tombstone）只在联通时 best-effort 推送，不落盘、不随全量对账传播；
   释放端断联重启后连本端都忘了这笔释放。
4. split-brain 仲裁只在本端删行，对端下轮对账把被裁租约再推回来（同类复活问题）。

### 修复内容

- **持久化 tombstone**：新增 `tombstones` 表（`CREATE TABLE IF NOT EXISTS`，原 SQLite 卷原地升级、
  数据不清空）。释放在同一事务里「写 tombstone（version=租约版本+1）+ 删租约」，
  宕机也不会只落一半；断联时本地落盘即回 ACK，本端持有的地址随即可重新发放。
- **tombstone 随对账传播**：`/internal/reconcile` 报文与响应都携带
  `leases + tombstones + addresses`。归并顺序为「先 tombstone、再地址、后租约」：
  版本 ≤ tombstone 的本地租约一律清杀（平手算释放赢），被 tombstone 覆盖的对端租约直接丢弃——
  释放前生成的旧快照即使晚到也无法复活旧租约。
- **版本单调不回退**：新租约版本 = max(旧租约, tombstone) + 1，释放后重领的新租约必然压过
  对端的释放前副本，重连后两台都按新租约办理。
- **续租拒绝已释放租约**：无租约但有 tombstone 时续租返回 `NAK_RELEASED`（区别于 `NAK_UNKNOWN_LEASE`）。
- **split-brain 防复活**：仲裁裁掉的租约转 tombstone，随对账同步到对端，不再来回抖动。
- **慢对端不拖垮释放**：联通时在现有同步超时（2s）内等 tombstone 推送确认，
  超时/失败仍按本地释放成功处理，差额由重连对账补齐；推送异常不再可能反过来让释放失败。
- **可观测**：`/status` 增加 `tombstones` 列表，`/dhcp/lease/{mac}` 同时返回租约与 tombstone，
  事件日志记录「并入释放标记 / 释放标记生效 / 忽略迟到旧租约」。

### 实测结果（本机，2026-12-07）

环境无 Docker，采用本机双进程实测；测试共 **33 项全部通过**
（`pytest tests/`：编解码 5、引擎一致性 18、真实双 uvicorn 进程 + 真实 UDP 端到端 10）。
修复前用引擎级复现脚本确认过故障（旧租约 v3 复活、盖掉新地址 .12、现任占用者被仲裁踢掉），
修复后同一脚本输出「符合预期」。

关键场景（`scripts/run_scenario.py` 与手工 curl 实测输出摘要）：

1. **联通借址（真实 UDP 四步握手）**：A 发完自有 5 个地址（.11–.15）后，
   第 6 台设备 DISCOVER 经 UDP 从 B 借到 `.16`，OFFER/ACK 一致；B 可发集合立即减 1。
2. **断联各自发放**：`/control/link {"online":false}` 后，A 再领址收到
   `NAK POOL_EXHAUSTED「本端持有地址已全部分配，且同步链路断开，无法向对端借址」`；
   B 继续独立发完剩余 4 个地址后同样 NAK，两侧发放 IP 集合互不相交。
3. **模拟时钟推进 200s（TTL=120）**：两侧全部租约变过期，地址回到可发集合并成功重新发放。
4. **重连对账 + 跨侧续租**：恢复链路后两侧租约均合并为 10 条；断联期间 B 侧发放的租约，
   重连后在 A 侧 HTTP 续租与 UDP REQUEST 续租均成功返回 ACK。
5. **断联释放不复活**：两台同持 `10.0.0.12` 租约 → 断联 → A 释放（ACK，
   tombstone v2 落盘，地址立即回到 A 可发集合）→ B 断联中仍持旧副本 →
   重连对账后 **A/B 两侧租约均为 None**，两侧续租均 `NAK_RELEASED`，多轮对账不复活。
6. **释放端断联重启（同一 SQLite 卷）**：A 释放后 `kill` 并用同一 `data/dhcp-a.db` 重启，
   链路开关仍是断开、tombstone 仍在、租约不存在；重连对账后两台都查不到该租约，
   续租均 `NAK_RELEASED`。（e2e `test_08` 自动化覆盖同一路径。）
7. **释放后在释放端重领新地址**：断联中其它终端领走旧地址 `.12`，原终端重领 `.13`(v4)；
   重连对账后两台均为 `.13(v4)`，旧地址归新占用者，全量扫描无重复有效租约 IP。
8. **迟到快照注入**：把 B 在释放前生成的全量快照（含旧租约）在释放后
   POST 到 A 的 `/internal/reconcile`，A 租约保持 None；双向对账后 B 也为 None。
9. **真实 UDP 释放**：`dhcp_client.py release` 收到 ACK，`/dhcp/lease/{mac}` 返回
   `lease:null + tombstone`；对端不可达时释放仍按本地成功处理（引擎测试注入 `SyncUnavailable` 验证）。
10. **借址保护回归**：周期性全量对账不会把借出地址 holder 抢回出借方
    （`test_borrowed_address_not_revoked_by_periodic_reconcile`）。

### 早期版本回归记录（修复前基线，同日）

- 单有效租约校验：全量扫描有效租约 IP，无重复地址。
- 真实 UDP NAK：填满 B 后对其 UDP 发 DISCOVER，收到二进制 NAK 报文，客户端退出码 2。
- 借址保护回归：修复了周期性全量对账会把借出地址 holder 抢回出借方的缺陷。

## 4. 待补项 / 已知简化

- **DHCP 报文是 RFC 子集**：只实现 6 类消息与 4 个选项（50/51/53/54），
  未实现广播标志、DHCPDECLINE/INFORM、option 82、FQDN 等；RELEASE 按演练需要回 ACK（RFC 规定不回应）。
- **时钟为单侧独立模拟时钟**：两侧时钟需分别 advance，未做 NTP 式时钟同步或漂移模拟；
  进程重启后模拟时钟归零（租约到期时刻是模拟时间轴上的绝对值，重启后需重新 advance 对齐）。
- **tombstone 无垃圾回收**：释放标记按 MAC 永久保留（审计需要），
  长期运行可再补「全集群同 MAC 新租约版本稳定超过 tombstone 后回收」的 GC 策略。
- **tombstone 平手算释放赢**：断联期间若终端在一侧释放、又在另一侧续租（同版本号撞车），
  对账时按释放处理；终端时间语义上“释放后又续租”本就矛盾，此处选择让释放更粘。
- **推送在引擎锁内等对端**：写操作后的 best-effort 推送会在现有同步超时（2s）内阻塞同端其它
  DHCP 操作；如需更低延迟可改为落盘后先回 ACK、异步推送（语义已允许，对账会补齐差额）。
- **split-brain 仲裁策略简单**：同 IP 冲突按 version 取高、再按 MAC 字典序兜底，
  未实现 RFC 2131 的冲突探测（免费 ARP/DECLINE 闭环）。
- **借址不自动归还**：地址随 holder 转移，释放租约后 holder 不变；
  已有 `/internal/return` 接口但未编排自动回收策略。
- **无鉴权**：控制台与内部接口默认信任网络，生产化需加认证与网络隔离。
- **持久化与并发**：SQLite 单文件 + 进程内 asyncio 锁，仅适用单机演练，未压测高并发。
- Compose 文件因当前环境无 Docker 仅做了人工结构核对，未在本机实际 `docker compose up`。
