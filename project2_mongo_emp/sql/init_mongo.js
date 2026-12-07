// =====================================================================
// 项目二：员工信息管理系统 —— MongoDB 初始化脚本
// 角色：派生读库（只读投影），由 outbox_worker 幂等写入，页面只读不写
// 执行：mongosh "mongodb://127.0.0.1:27017" --quiet sql/init_mongo.js
//      或  mongosh --quiet --eval "load('sql/init_mongo.js')"
// =====================================================================

const DB_NAME = 'emp_mgmt';
const OPLOG_TTL_DAYS = 30; // 与 .env 中 OPLOG_TTL_DAYS 保持一致

// 注意：mongosh 内置全局变量 db，这里用 empDb 避免与内置 db 冲突
const empDb = db.getSiblingDB(DB_NAME);

// ---------------------------------------------------------------------
// 1) emp_wide 员工宽表（主档 + 弹性档案）
// ---------------------------------------------------------------------
empDb.createCollection('emp_wide');
empDb.emp_wide.createIndex({ emp_no: 1 }, { unique: true, name: 'uk_emp_wide_emp_no' });
empDb.emp_wide.createIndex({ name: 1 }, { name: 'idx_emp_wide_name' });
empDb.emp_wide.createIndex({ dept_name: 1, status: 1 }, { name: 'idx_emp_wide_dept_status' });
// 列表默认“按工号排序 + 分页”，补一个 (status, emp_no) 复合索引支撑有序扫描
empDb.emp_wide.createIndex({ status: 1, emp_no: 1 }, { name: 'idx_emp_wide_status_empno' });
// 入职时间区间筛选
empDb.emp_wide.createIndex({ hire_date: 1 }, { name: 'idx_emp_wide_hire_date' });

// ---------------------------------------------------------------------
// 2) dept_stats 部门统计（供 F6 报表秒开）
// ---------------------------------------------------------------------
empDb.createCollection('dept_stats');
empDb.dept_stats.createIndex({ dept_name: 1 }, { unique: true, name: 'uk_dept_stats_dept_name' });

// ---------------------------------------------------------------------
// 3) op_logs 操作日志（created_at 上建立 TTL 索引，自动过期）
// ---------------------------------------------------------------------
empDb.createCollection('op_logs');
empDb.op_logs.createIndex(
  { created_at: 1 },
  { name: 'ttl_op_logs_created_at', expireAfterSeconds: OPLOG_TTL_DAYS * 24 * 3600 }
);
empDb.op_logs.createIndex({ emp_no: 1, created_at: -1 }, { name: 'idx_op_logs_emp_created' });
// 事件号唯一索引：保证 Worker 重复投递时不会产生重复日志（幂等）
empDb.op_logs.createIndex({ event_id: 1 }, { unique: true, name: 'uk_op_logs_event_id' });

// ---------------------------------------------------------------------
// 4) emp_counter 仅用于“为何不用 MongoDB 自增器生成工号”的对比实验
//    业务代码不会使用它（工号唯一来源为 MySQL AUTO_INCREMENT）
// ---------------------------------------------------------------------
empDb.createCollection('emp_counter');
empDb.emp_counter.createIndex({ _id: 1 }, { name: 'pk_emp_counter' });

print('[init_mongo] 数据库 ' + DB_NAME + ' 初始化完成');
print('[init_mongo] emp_wide 索引: ' + empDb.emp_wide.getIndexes().map(function (i) { return i.name; }).join(', '));
print('[init_mongo] dept_stats 索引: ' + empDb.dept_stats.getIndexes().map(function (i) { return i.name; }).join(', '));
print('[init_mongo] op_logs 索引: ' + empDb.op_logs.getIndexes().map(function (i) { return i.name; }).join(', '));
