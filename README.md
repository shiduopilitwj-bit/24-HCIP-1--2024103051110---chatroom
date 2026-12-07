# Redis 聊天室（NoSQL 数据库课程设计 · 项目一）

基于 **Flask 2.x + MySQL 8.0 + Redis 5.0+** 实现的实时聊天室网站，运行端口 **5001**。

- 存储组合：MySQL 8.0（权威持久层）+ Redis 5.0+（实时缓存与状态层）
- 架构模式：分层单体架构 + 旁路缓存（Cache-Aside）+ 热冷分层存储
- 写路径：单条 Lua 脚本原子写 Redis，后台 Worker 从 Redis 安全队列幂等归档到 MySQL（3 秒内落库，进程崩溃零丢失）
- AI 助手：消息以 `@AI` 开头时异步调用大模型（OpenAI 兼容接口），Redis 冷却限流 15 秒，回复以「AI助手」身份走同一条归档链路

## 目录结构

```
├── README.md               # 项目简介、架构类型、运行步骤、验收对照表
├── requirements.txt        # 依赖清单
├── .gitignore              # 忽略 venv/、.env、__pycache__/、*.log、*.rdb
├── .env.example            # 环境变量模板（不含真实密码）
├── sql/
│   └── init.sql            # 建库建表脚本（可直接执行）
├── src/
│   ├── app.py              # Flask 启动入口与路由（视图层）
│   ├── config.py           # 配置加载（全部来自 .env）
│   ├── db.py               # MySQL 连接池 / Redis 客户端封装
│   ├── services/           # 业务逻辑层 + 异步归档 Worker
│   │   ├── auth_service.py     # 昵称原子占位、Token、审计事件
│   │   ├── message_service.py  # 热窗口、限流、回填、历史分页
│   │   ├── online_service.py   # 在线集合 + 活跃 Hash + 清理
│   │   ├── archive_worker.py   # 异步幂等归档队列
│   │   ├── health_service.py   # 持久层健康探测 + 架构监控指标
│   │   └── ai_service.py       # @AI 触发、冷却限流、上下文过滤、异步回复
│   └── templates/          # Jinja2 模板（base / login / chat / error）
├── tests/
│   ├── rebuild_redis.py    # 故障重建 + 双库对账
│   └── bench_test.py       # 并发登录、热窗口、P95、落库时延压测
└── docs/
    ├── architecture.md     # 架构说明、数据流向、表与 Key 清单
    └── 代码解析.md          # 逐模块代码解析（答辩用）
```

## 运行步骤

### 1. 准备数据库

```bash
# MySQL：建库建表
mysql -u root -p < sql/init.sql

# Redis：默认 6379 即可（无需额外初始化）
```

### 2. 安装依赖（Python 3.8+，建议 3.8~3.12）

```bash
python -m venv venv
# Windows
venv\Scripts\activate
# macOS / Linux
source venv/bin/activate

pip install -r requirements.txt
```

### 3. 配置环境变量

```bash
# 复制模板并按本机情况填写（.env 已被 .gitignore 忽略）
copy .env.example .env      # Windows
cp .env.example .env        # macOS / Linux
```

关键项：`MYSQL_USER` / `MYSQL_PASSWORD` / `MYSQL_DB`、`REDIS_HOST` / `REDIS_PORT`、`CHAT_PORT=5001`。
AI 功能（可选）：`AI_API_KEY` / `AI_BASE_URL` / `AI_MODEL` / `AI_BOT_NAME`；未配置 `AI_API_KEY` 时自动降级提示，不影响正常聊天。
**密钥只能写在 `.env`，`.env.example` 必须保持空值。**

### 4. 启动服务

```bash
python src/app.py
```

浏览器访问：<http://127.0.0.1:5001>

### 5. 运行测试脚本

```bash
# 故障重建 + 双库对账（差异应为 0）
python tests/rebuild_redis.py --yes

# 并发与性能压测（需先启动服务）
python tests/bench_test.py
```

## Redis Key 清单

| Key | 类型 | 用途 | 过期 |
| --- | --- | --- | --- |
| `chat:nicknames` | Set | 昵称原子去重 | 不过期 |
| `chat:token:<token>` | String | 会话令牌 | TTL 1800s，滑动续期 |
| `chat:hot_msgs` | List | 最近消息热窗口（最多 200 条） | 不过期，Lua 内 `LTRIM 0 199` |
| `chat:online` | Set | 在线昵称集合 | 不过期（登出/超时清理） |
| `chat:active` | Hash | 昵称 → 最后活跃时间戳 | 不过期 |
| `chat:limit:<nickname>:<md5>` | String | 防刷屏标记 | TTL 120s |
| `chat:archive_queue` | List | 归档安全队列（待归档任务） | 不过期，消费后移除 |
| `chat:archive_processing` | List | 归档处理中（`RPOPLPUSH` 取出即登记） | 不过期，成功后 `LREM` |
| `chat:lock:refill` | String | 热窗口回源互斥锁 | TTL 3s |
| `chat:ai_cooldown:<nickname>` | String | @AI 触发冷却标记 | TTL 15s |

## 接口一览

| 接口 | 说明 |
| --- | --- |
| `POST /login` | 昵称登录（`SADD` 原子占位），签发 Token Cookie |
| `POST /logout` | 登出，清理 Token 与在线状态 |
| `GET /chat` | 聊天室页面（服务端渲染首屏） |
| `GET /api/messages` | 最近 20 条消息 + 持久层状态 |
| `POST /api/send` | 发送消息（Lua 原子：限流 + 热窗口 + 裁剪 + 活跃 + 入归档队列） |
| `GET /api/history?before_id=<id>` | 历史翻页，直接查 MySQL，主键 id 游标，每页 20 条 |
| `GET /api/online` | 在线昵称列表与人数 |
| `GET /api/metrics` | 架构监控：热窗口长度、待归档队列、MySQL 已归档总数、持久层状态 |

发送内容以 `@AI`（不区分大小写）开头时，会在消息写入 Redis 之后异步触发 AI 回复，接口不等待大模型返回。

## 验收对照表

| 验收项 | 实现位置 | 说明 | 验证方式 |
| --- | --- | --- | --- |
| F1 昵称登录 | `services/auth_service.py` | 单条 Lua 脚本原子完成：`SADD` 昵称占位（保证昵称唯一，别人抢不走）+ 在线占用判定 + 登记在线/活跃 + 签发 Token；已注册昵称**不在线时可再次登录**，仍在线则拒绝；异步写 accounts + audit_logs；Token 写入 HttpOnly Cookie | `bench_test.py` 第 1 项：10 线程并发登录仅 1 次成功；登出后用同一昵称可再次登录 |
| F2 会话保持 | `services/auth_service.py` | `chat:token:*` TTL 1800，每次请求滑动续期；失效后页面/接口自动跳登录页 | 手动删除 Token 或等待 30 分钟后访问页面 |
| F3 消息展示 | `services/message_service.py` | 读 Redis 热窗口取 20 条；为空时持 `chat:lock:refill` 互斥锁回源 MySQL 取最近 200 条回填（不灌全量） | 清空 Redis 后进入聊天室观察自动回填 |
| F4 发送与限流 | `services/message_service.py`、`services/archive_worker.py` | ≤500 字；单条 Lua 脚本原子完成限流占位、LPUSH、LTRIM、刷新活跃、RPUSH 归档队列，命中限流返回剩余 TTL；Worker `RPOPLPUSH` 取出后批量 `INSERT IGNORE` | `bench_test.py` 第 2/3/4/5 项 |
| F5 在线用户 | `services/online_service.py` | 在线人数与昵称列表实时轮询；登出立即清理；10 分钟无活跃自动清理 | 登出后刷新侧栏；等待或手动改旧 `chat:active` 时间戳 |
| F6 历史翻页 | `services/message_service.py` | `/api/history?before_id=` 直接查 MySQL，主键 id 游标，每页 20 条，最早一页返回明确提示 | `bench_test.py` 第 6 项；页面点击“加载更早的消息” |
| 归档可靠性 | `services/archive_worker.py` | Redis List 安全队列；Worker 启动时把 `processing` 残留任务搬回队列，进程被杀 / MySQL 宕机后零丢失追平 | 手动 `RPUSH` 任务到 `chat:archive_processing` 后重启服务 |
| 架构监控 | `services/health_service.py`、`templates/chat.html` | `/api/metrics` 返回热窗口、归档队列、已归档总数、持久层状态；页面右上角可折叠【架构监控】卡片 | `bench_test.py` 第 7 项；页面右上角展开卡片 |
| AI 群聊助手 | `services/ai_service.py`、`services/message_service.py` | `@AI` 触发异步回复；`SET chat:ai_cooldown:<昵称> 1 NX EX 15` 冷却限流；读热窗口最近 10 条作上下文并过滤降级/过期文案；回复截断 250 字，以「AI助手」身份写热窗口并入归档队列；未配置密钥 / 超时 / 异常自动发降级提示 | 页面点击【@AI 提问】发送；15 秒内连发两次观察无第二次回复；不配置 `AI_API_KEY` 观察降级提示 |
| 故障降级 | `services/health_service.py`、模板 | MySQL 不可用时展示“持久层降级，历史消息暂不可查”，实时聊天继续 | 停掉 MySQL 后继续收发消息 |
| 双库一致性 | `tests/rebuild_redis.py` | 清空 Redis 后从 MySQL 重建昵称与最近 200 条热消息，保留待归档任务，输出差异报告 | 运行脚本，要求差异为 0 |
| 性能 | `tests/bench_test.py` | 发送接口 P95 < 100ms；消息落库时延 P95 < 3s；热窗口 ≤ 200 | 运行脚本查看报告 |

## 架构红线自查

1. **分层隔离**：`src/app.py` 与 `src/templates/*` 中没有任何 pymysql / redis / pymongo 调用，
   全部数据读写经由 `src/services/`。
2. **禁止跨库直接双写**：请求线程只写 Redis（单条 Lua 脚本），MySQL 写入统一由 `archive_worker` 异步完成。
3. **可解释性**：核心函数均配有中文注释（占位、Lua 原子脚本、安全队列、回源锁、id 游标、清理、归档、幂等）。
4. **密钥安全**：`AI_API_KEY` 仅从 `.env` 读取，只用于服务端拼接 `Authorization` 头，
   不出现在任何接口返回或模板中；`.env.example` 保持空值，`.env` 已被 `.gitignore` 忽略。

## 说明

- 昵称为“账号”语义：登录即注册，昵称在 `chat:nicknames` 中永久保留，登出不会释放昵称。
- 同一昵称可以再次登录：昵称已注册但当前不在线（已登出，或超过 10 分钟无活动）时允许重新登录并签发新 Token；
  昵称仍在线时拒绝登录，避免顶号与冒用。判定与登记在线、签发令牌在同一段 Lua 脚本内原子完成，
  因此 10 线程并发登录同一昵称依然只有 1 次成功。
- 归档队列为 Redis List（`chat:archive_queue` / `chat:archive_processing`），
  进程崩溃不会丢任务；Worker 重启时自动把处理中残留任务搬回队列追平。
- 入队用 `RPUSH`、出队用 `RPOPLPUSH`（LIFO），Worker 每轮抽干队列后按 `created_at` 升序排序再入库，
  以保证 MySQL 自增 id 与消息时间顺序一致（id 游标分页依赖该顺序）。
- @AI 回复不阻塞发送接口：`trigger()` 只做一次 Redis 冷却判断即起后台线程，
  大模型调用（最长 15 秒）在 `ai-reply` 线程内完成；AI 回复与用户消息共用同一条 `INSERT IGNORE` 归档链路。
- 详细架构与数据流向见 [docs/architecture.md](docs/architecture.md)。
- 逐模块代码解析（含函数行号与设计意图）见 [docs/代码解析.md](docs/代码解析.md)。
