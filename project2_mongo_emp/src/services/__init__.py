"""业务逻辑层。

- employee_service：命令侧（全部走 MySQL 本地事务，含 Outbox 事件写入）
- query_service：查询侧（全部只读 MongoDB 派生库）
- outbox_worker：独立同步 Worker（轮询 Outbox，幂等投影到 MongoDB）
"""
