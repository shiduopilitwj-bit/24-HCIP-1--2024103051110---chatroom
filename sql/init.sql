-- ============================================================================
-- 《NoSQL 数据库课程设计》项目一：Redis 聊天室
-- MySQL 8.0 权威持久层初始化脚本（可直接执行）
--
-- 执行方式：
--   mysql -u root -p < sql/init.sql
--   或在 MySQL 客户端内：source sql/init.sql;
--   或在 Navicat 中：右键连接 -> 运行 SQL 文件 -> 选择本文件
--
-- ----------------------------------------------------------------------------
-- 一、MySQL 在本项目中的角色
-- ----------------------------------------------------------------------------
--   Redis 是“实时层”，负责毫秒级读写：热窗口、在线状态、会话令牌、限流标记。
--   MySQL 是“权威持久层”，负责三件事：
--     1) 持久性：Redis 重启/断电可能丢数据，MySQL 保证消息与账号不丢；
--     2) 唯一性与幂等：靠唯一索引兜底（昵称唯一、消息归档幂等）；
--     3) 复杂查询：历史消息分页、审计追溯、统计报表。
--   写入方式为 Write-Behind：请求线程只写 Redis，后台归档线程异步批量写入 MySQL，
--   因此本脚本只需建库建表，不需要任何触发器或存储过程。
--
-- ----------------------------------------------------------------------------
-- 二、通用设计约定
-- ----------------------------------------------------------------------------
--   1. 所有表使用 InnoDB 引擎（支持事务、行锁、崩溃恢复）与 utf8mb4 编码（支持 emoji）。
--   2. nickname 列单独使用 utf8mb4_bin 排序规则（区分大小写、按字节比较），
--      目的是与 Redis Set 的“精确匹配”语义保持一致。
--      若使用默认的 utf8mb4_unicode_ci（大小写不敏感），会出现
--      “Redis 里 Wei 与 wei 是两个成员、MySQL 里却视为同一个”的情况，
--      导致双库昵称集合对账出现差异。
--   3. 时间列统一使用 DATETIME(3)，毫秒精度：消息发送时间需要毫秒，
--      同时避免同秒多条消息在排序时无法区分。
--   4. 主键统一为 BIGINT UNSIGNED AUTO_INCREMENT：自增 id 单调递增，
--      既作主键也作历史分页的游标（WHERE id < :before_id ORDER BY id DESC）。
--   5. 脚本使用 IF NOT EXISTS 与 INSERT IGNORE，可重复执行，不会破坏已有数据。
-- ============================================================================

CREATE DATABASE IF NOT EXISTS chat_room
  DEFAULT CHARACTER SET utf8mb4
  COLLATE utf8mb4_unicode_ci;

USE chat_room;

-- ----------------------------------------------------------------------------
-- 账号表 accounts
--
-- 作用：昵称（账号）的权威档案。Redis 的 chat:nicknames 负责“是否被占用”的
--       实时判定，本表负责“账号是否真实存在”的持久化记录。
--
-- 字段说明：
--   id            主键，自增
--   nickname      昵称，VARCHAR(32)，utf8mb4_bin 精确匹配；
--                 长度与配置项 NICKNAME_MAX_LEN 保持一致
--   created_at    注册时间（毫秒精度）
--   last_login_at 最近登录时间；归档线程用 INSERT ... ON DUPLICATE KEY UPDATE 刷新它
--   status        账号状态：1 正常，0 禁用（预留，便于后续封禁账号）
--
-- 索引说明：
--   PRIMARY KEY (id)                主键索引
--   UNIQUE uk_accounts_nickname    昵称唯一索引：Redis 掉数据后重建昵称集合时，
--                                  靠它保证不会写入重复昵称
--
-- 写入方：archive_worker 异步写入（登录时投递 account 任务）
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
-- 消息表 messages
--
-- 作用：聊天消息的最终归档表。Redis 的 chat:hot_msgs 只保留最近 200 条，
--       完整历史以本表为准（历史分页直接查本表）。
--
-- 字段说明：
--   id          主键，自增；同时是历史分页的游标。
--               归档线程会按 created_at 升序批量写入，保证 id 越大消息越新
--   msg_uuid    消息 UUID，幂等键。发送时生成，Redis 热窗口与本表共用同一个值
--   nickname    发送者昵称（AI 回复以预置账号“AI助手”写入）
--   content     消息内容，TEXT 类型；业务层限制最长 500 字
--   created_at  发送时间，毫秒精度
--
-- 索引说明：
--   PRIMARY KEY (id)                  主键索引；历史分页走主键范围扫描
--   UNIQUE uk_messages_msg_uuid       幂等键：归档用 INSERT IGNORE，
--                                     同一 msg_uuid 重复投递也只会落 1 行
--   KEY idx_messages_created_at       时间索引：按时间范围查询、热窗口回源
--   KEY idx_messages_nickname_id      复合索引：按昵称追溯某人的消息，
--                                     并支撑 (nickname, id) 的排序与分页
--
-- 写入方：archive_worker 批量 INSERT IGNORE（每批 100 条）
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
-- 审计表 audit_logs
--
-- 作用：记录登录 / 登出行为，用于安全审计与追溯（与业务消息分离，便于长期保留）。
--
-- 字段说明：
--   id          主键，自增
--   nickname    昵称
--   action      行为类型，ENUM('LOGIN','LOGOUT')：用枚举约束取值，
--               避免写入非法值（比用 VARCHAR 更严格，也更省空间）
--   ip          客户端 IP，VARCHAR(45)：兼容 IPv6（IPv6 最长 45 字符）
--   created_at  发生时间，毫秒精度
--
-- 索引说明：
--   PRIMARY KEY (id)                          主键索引
--   KEY idx_audit_logs_nickname_created       复合索引：按“昵称 + 时间”查询某人
--                                             某段时间的登录记录（最常见的审计查询）
--
-- 写入方：archive_worker 异步写入（登录/登出时投递 audit 任务）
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
-- 预置系统账号：AI 助手
--
-- 作用：AI 回复以该昵称写入 Redis 热窗口与 messages 表。
--       预置到 accounts 表后，清空 Redis 重建昵称集合时该账号不会丢失，
--       双库对账（tests/rebuild_redis.py）差异保持为 0。
--
-- 使用 INSERT IGNORE：昵称已有唯一索引，重复执行本脚本不会报错，
-- 也不会覆盖该账号已有的 created_at / last_login_at。
-- ----------------------------------------------------------------------------
INSERT IGNORE INTO accounts (nickname, created_at, last_login_at, status)
VALUES ('AI助手', NOW(3), NOW(3), 1);
