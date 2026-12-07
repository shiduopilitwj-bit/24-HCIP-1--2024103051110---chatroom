# 架构说明（项目二：员工信息管理系统）

## 1. 存储组合与分工

| 存储 | 角色 | 允许的读写 | 说明 |
| --- | --- | --- | --- |
| MySQL 8.0（`emp_mgmt`） | 权威主数据 + 事务边界 | 全部读写 | 工号、薪资、在职状态、弹性档案的唯一真相来源 |
| MongoDB 4.0+（`emp_mgmt`） | 派生读库 / 文档档案 | 页面只读；仅 Worker 可写 | 面向列表、详情、报表的宽表与预聚合 |

架构模式：**多语言持久化 + 权威库/派生库纵向分工 + Outbox 事务发件箱事件驱动最终一致**。

核心禁令：
1. 事务边界只覆盖 MySQL；
2. 业务接口内严禁直接双写 MongoDB；
3. 页面不得直接修改 MongoDB（写入必须回到 MySQL 命令侧）。

## 2. 数据流向

```
浏览器
  │  写（新增/修改/软删除/恢复）
  ▼
Flask 视图层 app.py ──► services/employee_service.py
                            │  单个 MySQL 本地事务
                            │  ├─ INSERT/UPDATE employees（乐观锁 version）
                            │  ├─ INSERT salary_logs（仅薪资变更）
                            │  └─ INSERT outbox_events（status=PENDING）
                            ▼
                     MySQL（权威库）
                            │  轮询 PENDING（按 event_id 升序）
                            ▼
              services/outbox_worker.py（独立进程/线程）
                            │  幂等投影 update_one(emp_no, upsert=True)
                            │  ├─ emp_wide    宽表覆盖更新
                            │  ├─ dept_stats  从权威库聚合后覆盖
                            │  └─ op_logs     追加操作日志（TTL 过期）
                            ▼
                     MongoDB（派生读库）
                            │  只读
                            ▼
浏览器 ◄── Flask 视图层 app.py ──► services/query_service.py
        读（列表 / 详情 / 部门统计）
```

## 3. MySQL 表清单

| 表 | 用途 | 关键约束 |
| --- | --- | --- |
| `departments` | 部门 | `dept_name` UNIQUE |
| `employees` | 员工主档 | `emp_no` 主键（AUTO_INCREMENT，事务内生成）；`dept_id` 外键；`status` 在职/离职软删除；`version` 乐观锁；复合索引 `(dept_id, status)` |
| `salary_logs` | 调薪流水 | 复合索引 `(emp_no, changed_at)` |
| `outbox_events` | 事务发件箱 | `event_id` 自增主键；`aggregate_id = emp_no`；`payload` JSON；`status` PENDING/DONE/FAILED；复合索引 `(status, event_id)` |

`payload` 结构（变更后全量快照 + 前后值）：

```json
{
  "emp_no": 8, "name": "张三", "dept_id": 1, "dept_name": "研发部",
  "salary": 18000.0, "hire_date": "2024-06-01", "status": "在职",
  "skills": ["Python"], "projects": ["数据中台"], "certificates": [],
  "version": 2, "operator": "web-admin",
  "before": { "...变更前快照..." },
  "after":  { "...变更后快照..." }
}
```

## 4. MongoDB 集合清单

| 集合 | 用途 | 索引 |
| --- | --- | --- |
| `emp_wide` | 员工宽表（主档 + 弹性档案） | `emp_no` UNIQUE、`name`、`(dept_name, status)`、`(status, emp_no)`、`hire_date` |
| `dept_stats` | 部门统计（报表秒开） | `dept_name` UNIQUE |
| `op_logs` | 操作日志 | `created_at` TTL（默认 30 天）、`(emp_no, created_at)`、`event_id` UNIQUE（幂等） |
| `emp_counter` | 仅用于“为何不用 MongoDB 自增器”的对比实验 | `_id` |

## 5. 一致性与幂等设计

1. **事务原子性**：业务写与 Outbox 事件在同一 MySQL 事务内提交，杜绝“写了库但没发事件”。
2. **顺序性**：Worker 按 `event_id` 升序拉取，同一 `emp_no` 的事件严格按产生顺序消费；同一批内只投影该员工的最新快照。
3. **幂等投影**：`update_one({"emp_no": X, "proj_version": {"$lt": version}}, {...}, upsert=True)`。
   - 已存在更高版本 → 条件不匹配，upsert 触发 `emp_no` 唯一索引冲突（`DuplicateKeyError`），忽略即可；
   - 不存在或版本更旧 → 覆盖写入最新快照。
   因此重复投递、乱序重放都不会让派生库回退。
4. **操作日志幂等**：`op_logs.event_id` 唯一索引，重复投递不产生重复日志。
5. **统计口径一致**：`dept_stats` 不做增量累加，而是从权威库按部门聚合后覆盖写入（含调岗前的原部门），避免漂移。
6. **失败重试与告警**：`retry_count` 累加，超过 `WORKER_MAX_RETRY` 后置为 `FAILED` 并输出 ERROR 告警日志。

## 6. 并发控制

- 修改类操作携带 `version`，SQL 为 `UPDATE ... WHERE emp_no = ? AND version = ?`，受影响行数为 0 即判定版本冲突，返回 409 并提示刷新。
- 工号由 MySQL `AUTO_INCREMENT` 在事务内生成，10 线程并发新增不会撞号；`emp_counter` 仅保留作对比实验。

## 7. 分层红线自查

1. `src/app.py` 与 `src/templates/*` 中没有任何 pymysql / pymongo 调用，全部读写经由 `src/services/`。
2. 写路径只有 MySQL；MongoDB 写入只发生在 `outbox_worker.py`。
3. 核心函数均配中文注释（校验、乐观锁、事务、幂等投影、统计重算、重试告警）。
