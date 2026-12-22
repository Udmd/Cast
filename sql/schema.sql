-- 基础版 v0.1：4 张表 + 演示账号。支持重复执行（会先删库）。
-- 聊天室的 room / room_member 两张表在 v0.4 加回来。
DROP DATABASE IF EXISTS zvcast;
CREATE DATABASE IF NOT EXISTS `zvcast`
  DEFAULT CHARACTER SET utf8mb4
  COLLATE utf8mb4_unicode_ci;

USE `zvcast`;

-- 用户表：账户与密码。password_hash 是前端 MD5，教学简化（v0.6 换加盐慢哈希）。
CREATE TABLE IF NOT EXISTS `user` (
  `id` BIGINT NOT NULL AUTO_INCREMENT,
  `account` VARCHAR(64) NOT NULL UNIQUE,
  `name` VARCHAR(64) NOT NULL DEFAULT '',
  `password_hash` VARCHAR(128) NOT NULL,
  `created_at` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_account` (`account`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- 会话表。基础版只有单聊；type / room_id 留给 v0.4 聊天室。
-- last_msg_seq 是已落盘水位（persisted），只由 Job Persist 用 GREATEST 抬高。
CREATE TABLE IF NOT EXISTS `session` (
  `id` BIGINT NOT NULL AUTO_INCREMENT,
  `session_id` VARCHAR(128) NOT NULL,      -- single:{min_uid}:{max_uid}
  `type` TINYINT NOT NULL DEFAULT 0,       -- 0=single
  `user1_id` BIGINT DEFAULT 0,             -- 单聊较小 uid
  `user2_id` BIGINT DEFAULT 0,             -- 单聊较大 uid
  `room_id` BIGINT DEFAULT 0,              -- 基础版恒为 0
  `last_msg_seq` BIGINT NOT NULL DEFAULT 0,
  `created_at` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_session_id` (`session_id`),
  KEY `idx_user1` (`user1_id`),
  KEY `idx_user2` (`user2_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- 消息表。主键即业务唯一键 (session_id, msg_seq)：Kafka 至少一次投递的重复靠它吸收。
CREATE TABLE IF NOT EXISTS `message` (
  `session_id` VARCHAR(128) NOT NULL,
  `msg_seq` BIGINT NOT NULL,             -- 会话内序号，Redis INCR 发放
  `sender_id` BIGINT NOT NULL,
  `msg_type` VARCHAR(32) NOT NULL DEFAULT 'text',
  `content_json` TEXT NOT NULL,
  `timestamp_ms` BIGINT NOT NULL,        -- 发送时间（毫秒）
  `client_msg_id` VARCHAR(128) NOT NULL DEFAULT '',
  `recalled` TINYINT NOT NULL DEFAULT 0,  -- 1=已撤回（content_json 置空）
  PRIMARY KEY (`session_id`, `msg_seq`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- 聊天室（订阅 + 在线投递）。room_id 为自增主键。
CREATE TABLE IF NOT EXISTS `room` (
  `id` BIGINT NOT NULL AUTO_INCREMENT,
  `name` VARCHAR(64) NOT NULL DEFAULT '',
  `description` VARCHAR(255) NOT NULL DEFAULT '',
  `owner_id` BIGINT NOT NULL,
  `max_members` INT NOT NULL DEFAULT 0,
  `created_at` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (`id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS `room_member` (
  `room_id` BIGINT NOT NULL,
  `user_id` BIGINT NOT NULL,
  `joined_at` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (`room_id`, `user_id`),
  KEY `idx_user` (`user_id`, `room_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- 群资料与持久成员。type=1 的会话 session_id = group:{gid}，room_id = gid。
CREATE TABLE IF NOT EXISTS `group_info` (
  `gid` BIGINT NOT NULL AUTO_INCREMENT,
  `name` VARCHAR(64) NOT NULL DEFAULT '',
  `owner_id` BIGINT NOT NULL,
  `created_at` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (`gid`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- group_member：join_seq 记录入群时会话序号，入群前历史不可见。
CREATE TABLE IF NOT EXISTS `group_member` (
  `gid` BIGINT NOT NULL,
  `user_id` BIGINT NOT NULL,
  `role` TINYINT NOT NULL DEFAULT 0,       -- 0=member, 1=owner
  `join_seq` BIGINT NOT NULL DEFAULT 0,    -- 入群时 session:<sid>:seq 水位
  `joined_at` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (`gid`, `user_id`),
  KEY `idx_user` (`user_id`, `gid`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- 仅自己删除：按 (user_id, session_id, msg_seq) 隐藏，不影响对方。
CREATE TABLE IF NOT EXISTS `user_message_hidden` (
  `user_id` BIGINT NOT NULL,
  `session_id` VARCHAR(128) NOT NULL,
  `msg_seq` BIGINT NOT NULL,
  `created_at` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (`user_id`, `session_id`, `msg_seq`),
  KEY `idx_session` (`session_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- 用户会话状态表：每个用户在每个会话的已读游标
CREATE TABLE IF NOT EXISTS `user_session_state` (
  `id` BIGINT NOT NULL AUTO_INCREMENT,
  `user_id` BIGINT NOT NULL,
  `session_id` VARCHAR(128) NOT NULL,
  `read_seq` BIGINT NOT NULL DEFAULT 0,     -- 已读到的最大 msg_seq
  `last_visit_at` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_user_session` (`user_id`, `session_id`),
  KEY `idx_session` (`session_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- 演示账号（密码均为 123456，MD5 为 e10adc3949ba59abbe56e057f20f883e）
INSERT IGNORE INTO `user` (`id`, `account`, `name`, `password_hash`) VALUES
(1, 'alice', 'Alice', 'e10adc3949ba59abbe56e057f20f883e'),
(2, 'bob', 'Bob', 'e10adc3949ba59abbe56e057f20f883e'),
(3, 'carol', 'Carol', 'e10adc3949ba59abbe56e057f20f883e'),
(4, 'dave', 'Dave', 'e10adc3949ba59abbe56e057f20f883e');
