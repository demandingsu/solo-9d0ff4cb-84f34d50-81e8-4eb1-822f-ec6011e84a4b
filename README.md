# 充装站气瓶封签 · 离线换库切流演练系统

气瓶封签含 **唯一整数封签号、钢印号、净重、作废状态**。旧库预置 200 张历史封签，
现场客户端在不停机的情况下持续 **新签 / 按号复秤改重 / 作废 / 查单**，值班员通过网页
分三步完成换库切流，并可在停写旧库前模拟新库写入故障、验证退回与重新追平。

## 一、五个容器（docker compose）

| 容器 | 镜像/构建 | 职责 |
| --- | --- | --- |
| `olddb` | postgres:16-alpine | 独立旧库，预置 200 张历史封签（封签号 100001–100200，含 5 张作废），停写后冻结只读 |
| `newdb` | postgres:16-alpine | 独立新库，初始为空，追平后与旧库逐单一致，切流后承接全部读写 |
| `mq` | redis:7-alpine | 消息队列（Redis Streams 消费组），双写事件流，故障时未确认事件不丢 |
| `sealweb` | 本地构建（Python 标准库 HTTP + psycopg2/redis） | 封签服务网页：业务 API、切流控制、对账、值班页面 |
| `loadclient` | 本地构建（纯标准库） | 并发压测客户端，多线程持续新签/改重/作废/查单，网页启停，回传计数与台账 |

整套系统不依赖任何外部网络，镜像拉取到本地后可完全离线运行。

## 二、快速开始

```bash
docker compose up -d --build
# 五容器健康后打开值班网页
open http://127.0.0.1:18080

# 命令行一键冒烟（完整切流 + 故障退回 + 对账断言）
./scripts/smoke_compose.sh

# 无 Docker 环境时，用纯标准库本地演练（与容器内同一份核心代码，55 项断言）
python3 -I scripts/local_demo.py
```

网页端口与数据库端口：网页 `18080`、旧库 `15432`、新库 `15433`、MQ `16379`。
重置环境：`docker compose down -v`。

## 三、切流状态机

| 阶段 | 写路径 | 读路径 | MQ |
| --- | --- | --- | --- |
| `DUAL_WRITE` 双写 | 旧库主写，事件入 MQ 回放入新库 | 旧库 | 实时回放 |
| `CATCHING_UP` 追平中 | 同双写 | 旧库 | 全量快照事件 + 实时事件，版本保护回放 |
| `READ_NEW` 切读新库 | 仍双写旧库 | **新库** | 实时回放 |
| `FALLBACK` 故障退回 | **只写旧库**（新库写故障模拟） | 旧库 | 回放暂停，事件保留不丢 |
| `CUTOVER` 停写完成 | **只写新库**，旧库冻结 | 新库 | 排空后不再需要 |

网页上按顺序操作：**① 启动追平同步 → ② 切读新库 → ③ 停写旧库**。

### 故障演练（仅停写旧库前可用）

1. 在 `DUAL_WRITE / CATCHING_UP / READ_NEW` 任意时点点击“模拟新库写入故障”；
2. 阶段变为 `FALLBACK`：MQ 回放暂停（未确认消息留在消费组 PEL），全部写流量由旧库承接，
   压测请求不失败、不丢单；
3. 点击“解除故障恢复”，回到故障前阶段；
4. 重新点击“启动追平同步”，退回期间落旧库的封签以快照事件补齐到新库，随后继续切流。

## 四、关键正确性设计

### 1. 封签号永不重复

- 旧库序列固定从 `100201` 起（历史号段 100001–100200 之后）；
- 双写期新库 **禁止本地自签**，只接收 MQ 回放，从根上杜绝新库自签号与回放号段撞号；
- 停写切流时先排空 MQ，再在服务锁内把新库序列对齐到“旧库最大号 + 1”并启用自签，
  带撞号防护断言；故障退回再切不会与历史单或已签单重号。

### 2. 已确认的新签、改重、作废全程保留（版本保护）

每张封签带单调递增 `version`。新库回放统一走版本保护 upsert：

```sql
ON CONFLICT (seal_no) DO UPDATE ... WHERE seals.version < EXCLUDED.version
```

目标行版本不低于事件版本时直接跳过，因此存量追平的快照 **永远不会把已改重/已作废的
封签盖回旧值**。

### 3. 零丢单

- Redis Streams 消费组：处理失败不 `XACK`，消息留在 PEL，恢复后重投；
- 切读/切流前置条件都是队列严格排空（PEL + 未投递消息为 0）；
- 故障退回期间只写旧库，恢复后重新追平补齐，已确认操作不丢。

### 4. 停写旧库的双保险

应用层置旧库仓储只读（任何新增/修改直接拒绝），同时数据库角色
`seal_old_app` 收回写权限并设默认只读事务。

### 5. 对账（网页与 `POST /admin/reconcile`）

- **旧库快照 → 新库**：旧库每一单在新库都存在且版本不低于旧库（零丢失、零版本回退）；
  停写后新库独有的新签单独以 `new_only_count` 呈现；
- **压测已确认台账 → 新库**：已确认封签零丢失、零版本回退；停压后台账静止时与新库
  全字段逐单相等（净重、作废状态、版本）。

## 五、主要 HTTP 接口

业务（压测端）：`POST /api/seals/issue`、`POST /api/seals/reweigh`、
`POST /api/seals/void`、`GET /api/seals/<封签号>`、`GET /api/seals`

值班员：`POST /admin/catchup`、`/admin/read-new`、`/admin/cutover`、
`/admin/fault/on`、`/admin/fault/off`、`/admin/reconcile`、`GET /admin/status`

压测控制与回传：`POST /load/start|stop`、`GET /load/control`、
`POST /load/stats`、`POST /load/ledger`

## 六、目录结构

```
docker-compose.yml
olddb/init/01_init.sql        # 旧库表结构、序列、200 张历史封签、应用角色
newdb/init/01_init.sql        # 新库表结构、发号序列、应用角色
sealweb/                      # 封签服务（核心逻辑与存储解耦）
  app/core/                   # 领域模型、仓储/队列/状态抽象、切流状态机、内存实现
  app/infra/                  # PostgreSQL、Redis Streams、Redis 状态实现
  app/http_app.py  app/main.py
  static/                     # 值班网页（原生 HTML/CSS/JS，3 秒自动刷新）
loadclient/load_client.py     # 并发压测客户端（纯标准库）
scripts/local_demo.py         # 无 Docker 时的本地端到端演练（55 项断言）
scripts/smoke_compose.sh      # Docker 环境一键冒烟
```
