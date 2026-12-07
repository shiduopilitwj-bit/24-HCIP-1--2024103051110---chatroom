-- =====================================================================
-- 项目二：员工信息管理系统 —— MySQL 初始化脚本
-- 角色：权威主数据 + 事务边界（唯一可写数据源）
-- 执行：mysql -u root -p < sql/init_mysql.sql
-- 说明：MongoDB 侧仅作为派生读库，本脚本不会写入任何 MongoDB 数据。
-- =====================================================================

SET NAMES utf8mb4;
SET FOREIGN_KEY_CHECKS = 0;

CREATE DATABASE IF NOT EXISTS `emp_mgmt`
  DEFAULT CHARACTER SET utf8mb4
  COLLATE utf8mb4_general_ci;

USE `emp_mgmt`;

DROP TABLE IF EXISTS `outbox_events`;
DROP TABLE IF EXISTS `salary_logs`;
DROP TABLE IF EXISTS `employees`;
DROP TABLE IF EXISTS `departments`;

-- ---------------------------------------------------------------------
-- 1) 部门表
-- ---------------------------------------------------------------------
CREATE TABLE `departments` (
  `dept_id`   INT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT '部门主键',
  `dept_name` VARCHAR(64)  NOT NULL COMMENT '部门名称（唯一）',
  `manager`   VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '部门负责人',
  PRIMARY KEY (`dept_id`),
  UNIQUE KEY `uk_departments_dept_name` (`dept_name`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='部门表';

-- ---------------------------------------------------------------------
-- 2) 员工表（权威主档）
--    emp_no 由 MySQL 事务内 AUTO_INCREMENT 生成，严禁使用 MongoDB 自增器
--    version 为乐观锁版本号，每次更新 +1
--    skills / projects / certificates 为弹性档案（JSON），投影到 MongoDB 宽表
-- ---------------------------------------------------------------------
CREATE TABLE `employees` (
  `emp_no`       INT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT '员工工号（权威库生成）',
  `name`         VARCHAR(64)  NOT NULL COMMENT '姓名',
  `dept_id`      INT UNSIGNED NOT NULL COMMENT '所属部门',
  `salary`       DECIMAL(12,2) NOT NULL DEFAULT 0.00 COMMENT '月薪（元）',
  `hire_date`    DATE         NOT NULL COMMENT '入职日期',
  `status`       ENUM('在职','离职') NOT NULL DEFAULT '在职' COMMENT '在职/离职（软删除标记）',
  `skills`       JSON         NULL COMMENT '技能标签数组',
  `projects`     JSON         NULL COMMENT '参与项目数组',
  `certificates` JSON         NULL COMMENT '证书数组',
  `version`      INT UNSIGNED NOT NULL DEFAULT 1 COMMENT '乐观锁版本号',
  `updated_at`   DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP
                             ON UPDATE CURRENT_TIMESTAMP COMMENT '最后更新时间',
  PRIMARY KEY (`emp_no`),
  KEY `idx_employees_dept_status` (`dept_id`, `status`),
  CONSTRAINT `fk_employees_dept` FOREIGN KEY (`dept_id`)
    REFERENCES `departments` (`dept_id`) ON UPDATE CASCADE ON DELETE RESTRICT
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='员工表（权威主数据）';

-- ---------------------------------------------------------------------
-- 3) 薪资流水表（调薪审计）
-- ---------------------------------------------------------------------
CREATE TABLE `salary_logs` (
  `log_id`      BIGINT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT '流水主键',
  `emp_no`      INT UNSIGNED    NOT NULL COMMENT '员工工号',
  `old_salary`  DECIMAL(12,2)   NOT NULL COMMENT '变更前薪资',
  `new_salary`  DECIMAL(12,2)   NOT NULL COMMENT '变更后薪资',
  `changed_at`  DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '变更时间',
  `operator`    VARCHAR(64)     NOT NULL DEFAULT 'system' COMMENT '操作人',
  PRIMARY KEY (`log_id`),
  KEY `idx_salary_logs_emp_changed` (`emp_no`, `changed_at`),
  CONSTRAINT `fk_salary_logs_emp` FOREIGN KEY (`emp_no`)
    REFERENCES `employees` (`emp_no`) ON UPDATE CASCADE ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='薪资流水表';

-- ---------------------------------------------------------------------
-- 4) 事务发件箱表（Outbox）
--    与业务写操作在同一 MySQL 事务内落库，由独立 Worker 异步投递到 MongoDB
-- ---------------------------------------------------------------------
CREATE TABLE `outbox_events` (
  `event_id`     BIGINT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT '事件主键（消费顺序）',
  `aggregate_id` INT UNSIGNED    NOT NULL COMMENT '聚合根：员工工号',
  `event_type`   VARCHAR(32)     NOT NULL COMMENT 'EMP_CREATED/EMP_UPDATED/EMP_SOFT_DELETED/EMP_RESTORED',
  `payload`      JSON            NOT NULL COMMENT '事件载荷（变更后全量快照 + before/after）',
  `status`       ENUM('PENDING','DONE','FAILED') NOT NULL DEFAULT 'PENDING' COMMENT '投递状态',
  `retry_count`  INT UNSIGNED    NOT NULL DEFAULT 0 COMMENT '已重试次数',
  `created_at`   DATETIME(3)     NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '事件产生时间',
  PRIMARY KEY (`event_id`),
  KEY `idx_outbox_status_event` (`status`, `event_id`),
  KEY `idx_outbox_aggregate` (`aggregate_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='事务发件箱事件表';

-- ---------------------------------------------------------------------
-- 5) 初始化基础数据：部门
-- ---------------------------------------------------------------------
INSERT INTO `departments` (`dept_id`, `dept_name`, `manager`) VALUES
  (1, '研发部',   '张伟'),
  (2, '产品部',   '李娜'),
  (3, '设计部',   '王芳'),
  (4, '市场部',   '刘洋'),
  (5, '人力资源部', '陈静');

-- ---------------------------------------------------------------------
-- 6) 初始化演示员工（可选，删除本段即可从空库开始）
--    员工与对应 Outbox 事件在同一脚本内写入，Worker 启动后自动投影到 MongoDB
-- ---------------------------------------------------------------------
INSERT INTO `employees`
  (`emp_no`, `name`, `dept_id`, `salary`, `hire_date`, `status`, `skills`, `projects`, `certificates`)
VALUES
  (1, '赵一鸣', 1, 18500.00, '2021-03-01', '在职',
   '["Python","MySQL","MongoDB"]', '["统一权限平台","数据中台"]', '["软件设计师"]'),
  (2, '钱思远', 1, 21000.00, '2019-07-15', '在职',
   '["Java","Spring","Redis"]', '["订单中心重构"]', '["OCP"]'),
  (3, '孙晓雯', 2, 15800.00, '2022-05-09', '在职',
   '["需求分析","Axure"]', '["员工信息管理系统"]', '["PMP"]'),
  (4, '李嘉豪', 3, 13200.00, '2023-02-20', '在职',
   '["Figma","交互设计"]', '["品牌视觉升级"]', '[]'),
  (5, '周敏',   4, 12500.00, '2020-11-03', '在职',
   '["渠道拓展","数据分析"]', '["华东区推广"]', '[]'),
  (6, '吴天宇', 1, 26000.00, '2018-01-08', '离职',
   '["Go","Kubernetes"]', '["容器平台"]', '["CKA"]'),
  (7, '郑好',   5, 11800.00, '2023-08-14', '在职',
   '["招聘","绩效管理"]', '["校园招聘"]', '["人力资源管理师"]');

-- 演示员工对应的 Outbox 事件（payload 为变更后全量快照）
INSERT INTO `outbox_events` (`aggregate_id`, `event_type`, `payload`, `status`)
SELECT e.`emp_no`, 'EMP_CREATED',
       JSON_OBJECT(
         'emp_no', e.`emp_no`,
         'name', e.`name`,
         'dept_id', e.`dept_id`,
         'dept_name', d.`dept_name`,
         'salary', e.`salary`,
         'hire_date', DATE_FORMAT(e.`hire_date`, '%Y-%m-%d'),
         'status', e.`status`,
         'skills', COALESCE(e.`skills`, JSON_ARRAY()),
         'projects', COALESCE(e.`projects`, JSON_ARRAY()),
         'certificates', COALESCE(e.`certificates`, JSON_ARRAY()),
         'version', e.`version`,
         'operator', 'system',
         'before', NULL,
         'after', JSON_OBJECT(
           'emp_no', e.`emp_no`,
           'name', e.`name`,
           'dept_id', e.`dept_id`,
           'dept_name', d.`dept_name`,
           'salary', e.`salary`,
           'hire_date', DATE_FORMAT(e.`hire_date`, '%Y-%m-%d'),
           'status', e.`status`
         )
       ),
       'PENDING'
FROM `employees` e
JOIN `departments` d ON d.`dept_id` = e.`dept_id`;

SET FOREIGN_KEY_CHECKS = 1;
