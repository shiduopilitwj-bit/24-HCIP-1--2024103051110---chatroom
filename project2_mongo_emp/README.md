# 员工信息管理系统（NoSQL 数据库课程设计 · 项目二）

基于 **Flask 2.x + MySQL 8.0 + MongoDB 4.0+** 实现的员工信息管理系统，运行端口 **5002**。

- 存储组合：MySQL 8.0（权威主数据与事务）+ MongoDB 4.0+（派生读库与文档档案）
- 架构模式：多语言持久化 + 权威库/派生库纵向分工 + Outbox 事务发件箱事件驱动最终一致
- 事务边界只覆盖 MySQL；业务接口内不双写 MongoDB；页面只读 MongoDB

## 目录结构

```
├── README.md               # 项目简介、运行步骤、验收对照表
├── requirements.txt        # 依赖清单
├── .gitignore              # 忽略 venv/、.env、__pycache__/、*.log
├── .env.example            # 环境变量模板（不含真实密码）
├── sql/
│   ├── init_mysql.sql      # MySQL 建库建表 + 演示数据 + Outbox 事件
│   └── init_mongo.js       # MongoDB 集合与索引（含 TTL 索引）
├── src/
│   ├── app.py              # Flask 启动入口与路由（视图层）
│   ├── config.py           # 配置加载（全部来自 .env）
│   ├── db.py               # MySQL 连接池 / 事务上下文 / Mongo 客户端
│   ├── services/
│   │   ├── employee_service.py  # 命令侧：新增/修改/软删除/恢复（MySQL 事务）
│   │   ├── query_service.py     # 查询侧：列表/详情/部门统计（只读 MongoDB）
│   │   └── outbox_worker.py     # 独立同步 Worker（幂等投影 + 重试告警）
│   └── templates/          # Jinja2 模板（base/list/detail/form/stats/left/error）
├── tests/
│   ├── reconcile.py        # 双库对账（差异应为 0）
│   └── bench_emp.py        # 并发新增、1 万条压测、投影延迟、Worker 停机重启
└── docs/
    └── architecture.md     # 架构说明、数据流向、表与集合清单
```

## 运行步骤

### 1. 准备数据库

```bash
# MySQL：建库建表（会创建 emp_mgmt 库）
mysql -u root -p < sql/init_mysql.sql

# MongoDB：建集合与索引（会创建 emp_mgmt 库）
mongosh "mongodb://127.0.0.1:27017" --quiet sql/init_mongo.js
```

### 2. 安装依赖（Python 3.8+，建议 3.8~3.12）

```bash
python -m venv venv
venv\Scripts\activate        # Windows
# source venv/bin/activate   # macOS / Linux
pip install -r requirements.txt
```

### 3. 配置环境变量

```bash
copy .env.example .env      # Windows
# cp .env.example .env      # macOS / Linux
```

关键项：`MYSQL_USER` / `MYSQL_PASSWORD` / `MYSQL_DB=emp_mgmt`、`MONGO_URI` / `MONGO_DB=emp_mgmt`、`EMP_PORT=5002`。

### 4. 启动服务（两个进程）

```bash
# 进程 1：Web 服务（端口 5002）
python src/app.py

# 进程 2：独立 Outbox 同步 Worker（必须启动，否则读库不会更新）
python src/services/outbox_worker.py
```

浏览器访问：<http://127.0.0.1:5002>

Worker 其他启动方式：

```bash
# 单次消费当前积压事件后退出（测试/追平用）
python src/services/outbox_worker.py --once

# 调整批大小与轮询间隔
python src/services/outbox_worker.py --batch-size 500 --poll-interval 0.1

# 内嵌线程模式：把 .env 中 WORKER_EMBEDDED=1，由 app.py 自动拉起（不推荐，进程重启会中断同步）
```

运维提示：`/health` 可查看 Outbox 状态分布；`FAILED` 事件需排查后重置为 `PENDING` 才会被重新消费：

```sql
UPDATE outbox_events SET status = 'PENDING', retry_count = 0 WHERE status = 'FAILED';
```

## 测试脚本使用说明

```bash
# 1) 双库对账（先等 Outbox 追平，差异应为 0）
python tests/reconcile.py --wait 30

# 2) 压测（会写入约 1 万条压测数据）
#    建议先停掉手动启动的 Worker，由脚本自行管理 Worker 生命周期（含停机/重启项）
python tests/bench_emp.py

#    若保留自己的 Worker 运行，则用下面的方式并跳过停机/重启项
python tests/bench_emp.py --no-manage-worker

#    常用参数
python tests/bench_emp.py --threads 10 --bulk 10000 --sample 300 --rounds 200 --backlog 200
python tests/bench_emp.py --skip-bulk      # 已有 1 万条数据时跳过造数
```

压测脚本包含四个验收项：

| 项 | 内容 | 通过标准 |
| --- | --- | --- |
| A | 10 线程并发新增员工 | 生成 10 个不同工号且无异常 |
| B | 批量 1 万条数据后做列表查询 | explain 命中 IXSCAN、无 COLLSCAN，P95 < 200ms |
| C | 事件产生 → 投影完成延迟 | P95 < 1s |
| D | Worker 停机后重启 | 停机期间积压不丢失，重启后追平 |

## 验收对照表

| 验收项 | 实现位置 | 说明 | 验证方式 |
| --- | --- | --- | --- |
| F1 员工列表 | `services/query_service.py`、`templates/list.html` | 只读 `emp_wide`；按部门、入职时间区间筛选，按工号排序，默认每页 20 条 | 访问 `/employees`，`bench_emp.py` B 项 |
| F2 员工详情 | `services/query_service.py`、`templates/detail.html` | 主档 + 技能/项目/证书，缺失字段优雅不显示 | 访问 `/employees/<工号>` |
| F3 新增员工 | `services/employee_service.py` | 字段白名单校验；同一事务内生成工号、写 `employees` 与 `outbox_events` | 表单提交；`bench_emp.py` A 项 |
| F4 修改员工 | `services/employee_service.py` | `version` 乐观锁；薪资变更同步写 `salary_logs`；同事务写事件 | 表单提交；并发提交返回 409 |
| F5 软删除与恢复 | `services/employee_service.py`、`/left` | 更新 `status` 并写事件；列表不展示但保留，可一键恢复 | 详情页软删除 → 离职恢复页恢复 |
| F6 部门统计 | `services/query_service.py`、`templates/stats.html` | 直读 `dept_stats`，按在职人数降序，秒开 | 访问 `/stats` |
| Outbox 同步 | `services/outbox_worker.py` | 轮询 PENDING、按 emp_no 顺序消费、幂等 upsert、聚合 `dept_stats`、写 `op_logs`、重试上限与告警 | `bench_emp.py` C/D 项 |
| 双库一致性 | `tests/reconcile.py` | 比对工号集合（缺档/幽灵档）、薪资、在职状态、部门统计 | 运行脚本，差异为 0 |
| 分层红线 | `src/app.py`、`src/templates/*` | 视图层无 pymysql / pymongo 调用 | 代码自查 |

## 架构红线自查

1. **分层隔离**：`src/app.py` 与 `src/templates/*` 中没有任何 pymysql / pymongo 调用，全部数据读写经由 `src/services/`。
2. **禁止跨库直接双写**：写请求只落 MySQL（业务表 + `outbox_events` 同一事务），MongoDB 写入只发生在 `outbox_worker.py`。
3. **派生库只读**：页面与查询接口只读 MongoDB，任何修改都回到 MySQL 命令侧。
4. **可解释性**：核心函数均配中文注释（校验、乐观锁、事务、幂等投影、统计重算、重试告警）。

详细架构与数据流向见 [docs/architecture.md](docs/architecture.md)。
