# 架构说明与数据流向

## 1. 架构类型

| 维度 | 选型 |
| --- | --- |
| 架构模式 | 分层单体架构（视图层 / 业务层 / 数据访问层） |
| 缓存模式 | 旁路缓存 Cache-Aside（读未命中回源 MySQL 并回填 Redis） |
| 存储分层 | 热冷分层：Redis 存最近 200 条热消息，MySQL 存全量冷数据 |
| 写路径 | Write-Behind：请求内只写 Redis，异步 Worker 幂等归档到 MySQL |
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
│  message_service  热窗口读写、限流、回填、历史分页 │
│  online_service   在线集合 + 活跃 Hash + 清理     │
│  archive_worker   异步归档队列（批量 INSERT IGNORE）│
│  health_service   持久层可用性探测（降级提示）      │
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
 accounts / messages /     chat:* 六类 Key
 audit_logs
```

## 3. 核心数据流向

### 3.1 登录（F1）

```
POST /login
  → auth_service.login()
      1) 校验昵称长度 1~32
      2) Redis SADD chat:nicknames <nickname>   ← 单条命令原子占位
           返回 1 → 占位成功；返回 0 → 昵称重复，拒绝
      3) Pipeline：SET chat:token:<token> <nickname> EX 1800
                   SADD chat:online <nickname>
                   HSET chat:active <nickname> <now>
      4) 投递异步任务：account（写 accounts 表）、audit（写 audit_logs 表）
  → 视图层把 Token 写入 HttpOnly Cookie
```

请求线程只写 Redis，MySQL 由后台 Worker 写入，**不在一次请求内跨库直接双写**。

### 3.2 会话校验（F2）

```
任意受保护请求
  → auth_service.resolve_session(token)
      GET chat:token:<token>        ← 不存在即视为过期，跳回登录页
      Pipeline: EXPIRE <token> 1800 / SADD online / HSET active
```

即“滑动过期”：30 分钟无任何请求后 Token 自动消失。

### 3.3 消息展示（F3）

```
GET /chat 或 GET /api/messages
  → message_service.get_recent_messages(20)
      LRANGE chat:hot_msgs 0 19
        ├─ 有数据 → 直接返回
        └─ 为空   → 回源 MySQL：ORDER BY created_at DESC LIMIT 200
                     加分布式锁 chat:lock:backfill
                     由旧到新 LPUSH 回填，再 LTRIM 0 199
                     返回前 20 条
```

只回填最近 200 条，严禁全量灌入。

### 3.4 发送消息与限流（F4）

```
POST /api/send
  → message_service.send_message()
      1) 校验非空、长度 <= 500
      2) SET chat:limit:<nickname>:<md5> 1 NX EX 120
           成功 → 允许发送
           失败 → 读取 TTL，返回“剩余 N 秒”错误
      3) Pipeline：LPUSH chat:hot_msgs <json>
                   LTRIM chat:hot_msgs 0 199
      4) 投递 message 归档任务
  → 后台 archive_worker：
      批量 INSERT IGNORE INTO messages (...) VALUES (...)
      （msg_uuid 唯一键保证幂等）
      MySQL 不可用时进入内存重试队列，恢复后自动补偿
```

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
GET /api/history?before=<最早已展示消息的时间>
  → message_service.get_history()
      SELECT ... FROM messages
      WHERE created_at < :before
      ORDER BY created_at DESC, id DESC
      LIMIT 21          ← 多取 1 条用于判断是否还有更早数据
      返回 20 条 + has_more
```

直接查询 MySQL，不经过 Redis；`has_more=false` 时前端提示“已经到最早的消息了”。

### 3.7 故障降级

```
MySQL 不可用时：
  - health_service.persistent_available() 返回 False
  - 页面顶部展示“持久层降级，历史消息暂不可查”
  - /api/history 返回 503 + 降级文案
  - 登录、发消息、在线列表、历史热窗口读取全部走 Redis，功能不受影响
  - 归档任务进入重试队列，MySQL 恢复后自动补齐
```

## 4. 表与 Redis Key 清单

### 4.1 MySQL 表（详见 sql/init.sql）

| 表 | 字段 | 约束 / 索引 |
| --- | --- | --- |
| accounts | id, nickname VARCHAR(32), created_at, last_login_at, status | PK(id)，UNIQUE(nickname) |
| messages | id, msg_uuid VARCHAR(64), nickname, content TEXT, created_at | PK(id)，UNIQUE(msg_uuid)，INDEX(created_at)，INDEX(nickname, id) |
| audit_logs | id, nickname, action ENUM('LOGIN','LOGOUT'), ip, created_at | PK(id)，INDEX(nickname, created_at) |

统一使用 InnoDB + utf8mb4；昵称列使用 `utf8mb4_bin`，与 Redis Set 的精确匹配语义保持一致，保证双库对账差异为 0。

### 4.2 Redis Key（统一 `chat:` 前缀）

| Key | 类型 | 说明 | 过期策略 |
| --- | --- | --- | --- |
| chat:nicknames | Set | 昵称原子去重（账号注册表） | 不过期 |
| chat:token:\<token\> | String | 会话令牌，value 为昵称 | TTL 1800 秒，每次请求滑动续期 |
| chat:hot_msgs | List | 最近消息热窗口，JSON 字符串 | 不过期，写入后 LTRIM 0 199 |
| chat:online | Set | 当前在线昵称集合 | 不过期（登出/超时清理） |
| chat:active | Hash | 昵称 → 最后活跃时间戳 | 不过期（随在线状态清理） |
| chat:limit:\<nickname\>:\<md5\> | String | 防刷屏标记 | TTL 120 秒 |

辅助 Key：`chat:lock:backfill`（回填分布式锁，TTL 10 秒）。

## 5. 一致性与幂等设计

1. **昵称唯一**：Redis SADD 单命令原子占位，MySQL `accounts.nickname` 唯一索引兜底。
2. **消息幂等**：`msg_uuid` 在生成时即写入 Redis 消息体，归档使用 `INSERT IGNORE`，
   重试或重复消费都不会产生重复行。
3. **顺序**：归档 Worker 为单线程 FIFO 队列，消息落库顺序与发送顺序一致。
4. **重建**：`tests/rebuild_redis.py` 以 MySQL 为唯一权威源，清空 Redis 后重建昵称集合与最近 200 条热消息，并输出双库差异报告（应为 0）。
