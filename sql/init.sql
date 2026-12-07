-- ============================================================================
-- 《NoSQL 数据库课程设计》项目一：Redis 聊天室
-- MySQL 8.0 权威持久层初始化脚本（可直接执行）
--
-- 执行方式：
--   mysql -u root -p < sql/init.sql
--   或在 MySQL 客户端内：source sql/init.sql;
--
-- 说明：
--   1. 所有表使用 InnoDB 引擎与 utf8mb4 编码；
--   2. nickname 列使用 utf8mb4_bin，保证与 Redis Set 的“精确匹配”语义一致，
--      避免 MySQL 默认大小写不敏感排序规则导致双库昵称集合对账出现差异；
--   3. 脚本使用 IF NOT EXISTS，可重复执行，不会破坏已有数据。
-- ============================================================================

CREATE DATABASE IF NOT EXISTS chat_room
  DEFAULT CHARACTER SET utf8mb4
  COLLATE utf8mb4_unicode_ci;

USE chat_room;

-- ----------------------------------------------------------------------------
-- 账号表：昵称全局唯一（Redis chat:nicknames 为在线判定，MySQL 为权威档案）
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS accounts (
  id            BIGINT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT '主键',
  nickname      VARCHAR(32) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL COMMENT '昵称（账号）',
  created_at    DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '注册时间',
  last_login_at DATETIME(3) NULL DEFAULT NULL COMMENT '最近登录时间',
  status        TINYINT NOT NULL DEFAULT 1 COMMENT '状态：1 正常，0 禁用',
  PRIMARY KEY (id),
  UNIQUE KEY uk_accounts_nickname (nickname)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='账号表';

-- ----------------------------------------------------------------------------
-- 消息表：msg_uuid 唯一，用于异步归档的幂等写入（INSERT IGNORE）
-- 索引：created_at 支撑时间范围/分页；nickname,id 支撑按用户追溯
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS messages (
  id         BIGINT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT '主键',
  msg_uuid   VARCHAR(64) NOT NULL COMMENT '消息 UUID（幂等键）',
  nickname   VARCHAR(32) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL COMMENT '发送者昵称',
  content    TEXT NOT NULL COMMENT '消息内容（最长 500 字）',
  created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '发送时间（毫秒精度）',
  PRIMARY KEY (id),
  UNIQUE KEY uk_messages_msg_uuid (msg_uuid),
  KEY idx_messages_created_at (created_at),
  KEY idx_messages_nickname_id (nickname, id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='消息表';

-- ----------------------------------------------------------------------------
-- 审计表：记录登录 / 登出行为
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS audit_logs (
  id         BIGINT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT '主键',
  nickname   VARCHAR(32) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL COMMENT '昵称',
  action     ENUM('LOGIN','LOGOUT') NOT NULL COMMENT '行为类型',
  ip         VARCHAR(45) NULL DEFAULT NULL COMMENT '客户端 IP',
  created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '发生时间',
  PRIMARY KEY (id),
  KEY idx_audit_logs_nickname_created (nickname, created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='审计日志表';

-- ----------------------------------------------------------------------------
-- 预置系统账号：AI 助手（AI 回复以该昵称写入热窗口与消息表）
-- 使用 INSERT IGNORE 保证脚本可重复执行
-- ----------------------------------------------------------------------------
INSERT IGNORE INTO accounts (nickname, created_at, last_login_at, status)
VALUES ('AI助手', NOW(3), NOW(3), 1);
