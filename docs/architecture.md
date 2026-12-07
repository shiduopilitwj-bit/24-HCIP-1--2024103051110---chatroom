# 架构说明与数据流向

## 1. 架构类型

| 维度 | 选型 |
| --- | --- |
| 架构模式 | 分层单体架构（视图层 / 业务层 / 数据访问层） |
| 缓存模式 | 旁路缓存 Cache-Aside（读未命中回源 MySQL 并回填 Redis） |
| 存储分层 | 热冷分层：Redis 存最近 200 条热消息，MySQL 存全量冷数据 |
| 写路径 | Write-Behind：请求内单条 Lua 脚本原子写 Redis，Worker 从 Redis 安全队列幂等归档到 MySQL |
| 归档可靠性 | Redis List 安全队列（archive_queue / archive_processing），进程崩溃零丢失 |
| AI 助手 | 消息以 `@AI` 开头时异步调用 OpenAI 兼容接口，Redis 冷却限流 15 秒，异常自动降级 |
| 存储组合 | MySQL 8.0（权威持久层）+ Redis 5.0+（实时缓存与状态层） |

## 2. 分层结构

```
浏览器（Jinja2 页面 + 轮询 JS）
        │  HTTP（端口 5001）
        ▼
┌───────────────────────────────────────────────┐
│ 视图层  src/app.py + src/templates/*            │
│  - 只做参数解析、调用 services、渲染模板/JSON     │
│  - 严禁出现 pymysql / redis 客户端调用            │
└───────────────────────────────────────────────┘
        │
        ▼
┌───────────────────────────────────────────────┐
│ 业务层  src/services/*                          │
│  auth_service     昵称原子占位、Token、审计事件   │
│  message_service  Lua 原子发送、回源锁、id 游标   │
│  online_service   在线集合 + 活跃 Hash + 清理     │
│  archive_worker   Redis 安全队列归档（INSERT IGNORE）│
│  health_service   持久层探测 + 架构监控指标        │
│  ai_service       @AI 触发、冷却、上下文过滤、异步回复 │
└───────────────────────────────────────────────┘
        │                         │
        ▼                         ▼
┌──────────────────┐      ┌─────────────────────────────┐
│ src/db.py        │      │ src/db.py                    │
│ MySQL 连接池      │      │ Redis 客户端                 │
└──────────────────┘      └─────────────────────────────┘
        │                         │
        ▼                         ▼
   MySQL 8.0                  Redis 5.0+
 accounts / messages /     chat:* 十类 Key
 audit_logs
```

## 3. 核心数据流向（六条）

### 3.1 登录（F1）

```
POST /login
  → auth_service.login()
      1) 校验昵称长度 1~32
      2) 单条 Lua 脚本（EVAL，Redis 单线程原子执行）：
           SADD chat:nicknames <nickname>
             返回 1 → 首次注册，继续登录
             返回 0 → 昵称已注册，再看 HGET chat:active <nickname>
                        距今 < ACTIVE_TTL(600s) → 昵称在线占用，拒绝（防顶号/冒用）
                        无记录或已超时           → 允许老用户再次登录
           放行后同一脚本内继续：
             SADD chat:online <nickname>
             HSET chat:active <nickname> <now>
             SET  chat:token:<token> <nickname> EX 1800
      3) RPUSH chat:archive_queue：account（写 accounts 表）、audit（写 audit_logs 表）
  → 视图层把 Token 写入 HttpOnly Cookie
```

请求线程只写 Redis，MySQL 由后台 Worker 写入，**不在一次请求内跨库直接双写**。
“判重 → 判在线 → 登记在线 → 签发令牌”必须原子：若拆成多条命令，两个并发请求可能同时看到
“昵称已注册但尚未标记在线”而双双放行，合并为一段 Lua 后该窗口不存在，并发下仍只有 1 次成功。

### 3.2 会话校验（F2）

```
任意受保护请求
  → auth_service.resolve_session(token)
      GET chat:token:<token>        ← 不存在即视为过期，跳回登录页
      Pipeline: EXPIRE <token> 1800 / SADD online / HSET active
```

即“滑动过期”：30 分钟无任何请求后 Token 自动消失。

### 3.3 消息展示与回源（F3）

```
GET /chat 或 GET /api/messages
  → message_service.get_recent_messages(20)
      LRANGE chat:hot_msgs 0 19
        ├─ 有数据 → 直接返回
        └─ 为空   → SET chat:lock:refill 1 NX EX 3   ← 回源互斥锁
                     ├─ 抢到锁：SELECT ... ORDER BY id DESC LIMIT 200
                     │            由旧到新 LPUSH 回填，再返回前 20 条
                     └─ 没抢到锁：等待 3×0.1s 后读热窗口；
                                  仍为空则只读回源（不写缓存），防止缓存击穿
```

只回填最近 200 条，严禁全量灌入；互斥锁保证同一时刻只有一个请求回源。

### 3.4 发送消息与限流（F4）

```
POST /api/send
  → message_service.send_message()
      1) 校验非空、长度 <= 500
      2) 单条 Lua 脚本（EVAL，Redis 单线程原子执行）：
           SET chat:limit:<nickname>:<md5> 1 NX EX 120
             失败 → 返回 {0, TTL}，接口返回“剩余 N 秒”
             成功 → LPUSH chat:hot_msgs <json>
                    LTRIM chat:hot_msgs 0 199
                    HSET  chat:active <nickname> <now>
                    RPUSH chat:archive_queue <归档任务 JSON>
  → 后台 archive_worker：
      RPOPLPUSH chat:archive_queue → chat:archive_processing   ← 取出即登记
      按 created_at 升序排序后批量 INSERT IGNORE INTO messages (...)
      成功后 LREM chat:archive_processing 1 <任务>            ← 确认消费
      失败则任务留在 processing，指数退避重试；
      Worker 启动时把 processing 残留任务全部 RPOPLPUSH 搬回 queue 追平
```

限流、热窗口、裁剪、活跃刷新、入归档队列在一次 EVAL 内完成，不存在中间态。

### 3.5 在线用户（F5）

```
GET /api/online
  → online_service.get_online_snapshot()
      1) cleanup_inactive()：HGETALL chat:active，
         超过 600 秒未活跃的昵称 → SREM chat:online + HDEL chat:active
      2) SMEMBERS chat:online → 返回昵称列表与人数

登出：DELETE token + SREM online + HDEL active（立即生效）
兜底：后台线程每 60 秒执行一次 cleanup_inactive()
```

### 3.6 历史翻页（F6）

```
GET /api/history?before_id=<已加载的最小主键 id>
  → message_service.get_history(before_id)
      SELECT id, msg_uuid, nickname, content, created_at FROM messages
      WHERE id < :before_id
      ORDER BY id DESC
      LIMIT 21          ← 多取 1 条用于判断是否还有更早数据
      返回 20 条 + has_more + next_before_id（下一页游标）
      has_more=false 时返回 earliest=true 与提示“已经到最早的消息了”
```

直接查询 MySQL，不经过 Redis；游标基于主键 id，命中主键索引，翻页性能与数据量无关。
Worker 的排序补偿保证了 id 顺序与消息时间顺序一致。

## 3.7 故障降级

```
MySQL 不可用时：
  - health_service.persistent_available() 返回 False
  - 页面顶部展示“持久层降级，历史消息暂不可查”
  - /api/history 返回 503 + 降级文案
  - 登录、发消息、在线列表、热窗口读取全部走 Redis，功能不受影响
  - 归档任务保留在 archive_processing / archive_queue，MySQL 恢复后自动追平
```

## 3.8 架构监控

```
GET /api/metrics
  → health_service.metrics()
      Pipeline：LLEN chat:hot_msgs / LLEN chat:archive_queue
                LLEN chat:archive_processing / SCARD chat:online
      SELECT COUNT(*) FROM messages        ← MySQL 已归档总数
  → 页面右上角可折叠【架构监控】卡片，3 秒轮询刷新
```

## 3.9 @AI 助手（异步大模型回复）

```
POST /api/send（内容以 @AI 开头，不区分大小写）
  → message_service.send_message()   ← 用户消息仍走 3.4 的 Lua 原子链路，毫秒级返回
  → ai_service.trigger()
      1) SET chat:ai_cooldown:<nickname> 1 NX EX 15   ← 冷却限流，抢不到直接放弃
      2) 起后台线程 ai-reply 后立即返回（接口不等待大模型）
  → 后台线程 _reply_worker()
      1) 未配置 AI_API_KEY → 发送“AI 助手尚未配置（缺少 AI_API_KEY）”提示
      2) LRANGE chat:hot_msgs 0 29 取上下文，过滤降级/过期文案后保留最近 10 条
      3) POST {AI_BASE_URL}/chat/completions，timeout=15s，回复截断 250 字
      4) 以「AI助手」身份 Pipeline：LPUSH chat:hot_msgs → LTRIM 0 199 → RPUSH chat:archive_queue
      5) 超时 / 异常 / 空回复 → 发送“AI 助手暂时不可用”降级提示
```

AI 回复与用户消息共用同一条归档链路（`INSERT IGNORE` + `msg_uuid` 唯一键），
因此清空 Redis 重建后双库对账差异仍为 0；上下文读取会过滤服务自身发出的降级/过期文案，
避免模型被历史故障提示误导而自称“缺少密钥”。

## 4. 表与 Redis Key 清单

### 4.1 MySQL 表（详见 sql/init.sql）

| 表 | 字段 | 约束 / 索引 |
| --- | --- | --- |
| accounts | id, nickname VARCHAR(32), created_at, last_login_at, status | PK(id)，UNIQUE(nickname) |
| messages | id, msg_uuid VARCHAR(64), nickname, content TEXT, created_at | PK(id)，UNIQUE(msg_uuid)，INDEX(created_at)，INDEX(nickname, id) |
| audit_logs | id, nickname, action ENUM('LOGIN','LOGOUT'), ip, created_at | PK(id)，INDEX(nickname, created_at) |

统一使用 InnoDB + utf8mb4；昵称列使用 `utf8mb4_bin`，与 Redis Set 的精确匹配语义保持一致，保证双库对账差异为 0。
`sql/init.sql` 使用 `INSERT IGNORE` 预置系统账号 `AI助手`，作为 AI 回复的归档归属。

### 4.2 Redis Key（统一 `chat:` 前缀）

| Key | 类型 | 说明 | 过期策略 |
| --- | --- | --- | --- |
| chat:nicknames | Set | 昵称原子去重（账号注册表） | 不过期 |
| chat:token:\<token\> | String | 会话令牌，value 为昵称 | TTL 1800 秒，每次请求滑动续期 |
| chat:hot_msgs | List | 最近消息热窗口，JSON 字符串 | 不过期，Lua 内 LTRIM 0 199 |
| chat:online | Set | 当前在线昵称集合 | 不过期（登出/超时清理） |
| chat:active | Hash | 昵称 → 最后活跃时间戳 | 不过期（随在线状态清理） |
| chat:limit:\<nickname\>:\<md5\> | String | 防刷屏标记 | TTL 120 秒 |
| chat:archive_queue | List | 归档安全队列（待归档任务 JSON） | 不过期，消费后移除 |
| chat:archive_processing | List | 归档处理中（RPOPLPUSH 取出即登记） | 不过期，成功后 LREM |
| chat:lock:refill | String | 热窗口回源互斥锁 | TTL 3 秒 |
| chat:ai_cooldown:\<nickname\> | String | @AI 触发冷却标记 | TTL 15 秒 |

## 5. 一致性与幂等设计

1. **昵称唯一**：Redis SADD 单命令原子占位，MySQL `accounts.nickname` 唯一索引兜底；
   已注册昵称在不在线时可再次登录，仍在线则拒绝，避免顶号与冒用。
2. **发送原子性**：限流占位、热窗口写入、裁剪、活跃刷新、入归档队列在同一条 Lua 脚本中完成。
3. **消息幂等**：`msg_uuid` 在生成时即写入消息体，归档使用 `INSERT IGNORE`，重试或重复消费都不会产生重复行。
4. **归档零丢失**：任务先进入 Redis 队列，Worker 用 `RPOPLPUSH` 取出即登记到 processing，
   成功后才 `LREM`；进程被杀或 MySQL 宕机时任务留在 processing，
   Worker 重启时自动搬回队列追平。
5. **顺序补偿**：`RPUSH` 入队 + `RPOPLPUSH` 出队为 LIFO，Worker 每轮抽干队列后按 `created_at`
   升序排序再批量入库，保证 MySQL 自增 id 与发送顺序一致，id 游标分页才成立。
6. **防缓存击穿**：热窗口为空时用 `SET chat:lock:refill 1 NX EX 3` 互斥锁，
   未抢到锁的请求只读回源、不写缓存。
7. **重建**：`tests/rebuild_redis.py` 以 MySQL 为唯一权威源，清空 Redis 后重建昵称集合与最近 200 条热消息，
   同时保留归档队列中的待归档任务，并输出双库差异报告（应为 0）。
8. **AI 回复一致性**：AI 回复以「AI助手」身份写入热窗口并推入同一归档队列，走同一条 `INSERT IGNORE` 幂等链路；
   上下文读取时过滤服务自身发出的降级/过期文案，冷却限流用 `SET NX EX 15` 原子占位，
   未配置密钥或调用异常时自动发送降级提示，不影响正常聊天。

## 6. 为什么不能只用 Redis

| 维度 | 只用 Redis | MySQL + Redis（本项目） |
| --- | --- | --- |
| 数据持久性 | 内存存储，进程重启 / 断电 / 淘汰策略都会丢数据；RDB 快照是异步的，仍有丢失窗口 | MySQL InnoDB 提供事务与崩溃恢复，Redis 只做实时层，丢了可从 MySQL 重建 |
| 事务与一致性 | 只能单 Key 原子（Lua），跨 Key 需自行补偿；`MULTI/EXEC` 不支持回滚 | 账号、消息、审计日志可在 MySQL 事务内一致落库 |
| 历史查询 | List 只适合最近 N 条；按时间/昵称范围过滤、排序、分页需全量扫描 | MySQL 索引支持 `WHERE id < ?` 游标分页与多维检索，复杂度与数据量无关 |
| 存储成本 | 全量消息常驻内存，成本随数据量线性增长 | 热数据（最近 200 条）留内存，冷数据落磁盘，成本可控 |
| 统计与报表 | 需自行维护计数结构，且无法保证与明细一致 | `COUNT(*)`、聚合统计直接走 MySQL，明细与统计天然一致 |
| 可靠性语义 | 队列、锁、限流都靠 TTL 与内存结构，误删即永久丢失 | 权威数据在 MySQL，Redis 侧结构均可重建 |

结论：Redis 擅长**低延迟、可丢失、可重建**的实时状态（会话、在线、热窗口、限流、队列）；
MySQL 擅长**持久、事务、可检索**的权威数据。两者职责分离后，
Redis 宕机只影响实时体验，MySQL 宕机只影响历史查询，任一侧故障都不会造成数据永久丢失。
