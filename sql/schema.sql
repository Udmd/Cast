-- 基础版 v0.1：4 张表 + 演示账号。支持重复执行（会先删库）。
-- 聊天室的 room / room_member 两张表在 v0.4 加回来。
DROP DATABASE IF EXISTS zvcast;
CREATE DATABASE IF NOT EXISTS `zvcast`
  DEFAULT CHARACTER SET utf8mb4
  COLLATE utf8mb4_unicode_ci;

USE `zvcast`;

-- 用户表：账户与密码。
-- 口令哈希分列存储四个要素：
--   password_algo       加密算法（如 pbkdf2_sha256 / pbkdf2_sha512）
--   password_iterations 统一迭代次数
--   password_salt       每用户唯一 16 字节随机盐（hex）
--   password_hash       派生哈希（hex，长度由算法决定）
-- 旧库的 32 位 MD5 或 algo$iter$salt$hash 组合串由迁移脚本/登录懒升级拆分回写。
CREATE TABLE IF NOT EXISTS `user` (
  `id` BIGINT NOT NULL AUTO_INCREMENT,
  `account` VARCHAR(64) NOT NULL UNIQUE,
  `name` VARCHAR(64) NOT NULL DEFAULT '',
  `password_algo` VARCHAR(32) NOT NULL DEFAULT 'pbkdf2_sha256',
  `password_iterations` INT NOT NULL DEFAULT 100000,
  `password_salt` VARCHAR(64) NOT NULL DEFAULT '',
  `password_hash` VARCHAR(255) NOT NULL,
  `created_at` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_account` (`account`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- 会话表。type: 0=单聊, 1=群聊, 2=聊天室（session_id='room:{room_id}'，room_id 对应 room.id）。
-- last_msg_seq 是已落盘水位（persisted），只由 Job Persist 用 GREATEST 抬高。
CREATE TABLE IF NOT EXISTS `session` (
  `id` BIGINT NOT NULL AUTO_INCREMENT,
  `session_id` VARCHAR(128) NOT NULL,      -- single:{min_uid}:{max_uid}
  `type` TINYINT NOT NULL DEFAULT 0,       -- 0=single, 1=group, 2=room
  `user1_id` BIGINT DEFAULT 0,             -- 单聊较小 uid
  `user2_id` BIGINT DEFAULT 0,             -- 单聊较大 uid
  `room_id` BIGINT DEFAULT 0,              -- 聊天室房间 id（type=2）
  `last_msg_seq` BIGINT NOT NULL DEFAULT 0,
  `created_at` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_session_id` (`session_id`),
  KEY `idx_user1` (`user1_id`),
  KEY `idx_user2` (`user2_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- 会话序号持久预留水位。Logic 发号前先在 MySQL 原子预租一段号
-- （reserved_high = 已承诺可发出的最大 msg_seq），再在 Redis 内 INCR；
-- Redis 丢数据时从 reserved_high 之后续号，绝不与已落盘主键冲突。
CREATE TABLE IF NOT EXISTS `session_seq` (
  `session_id` VARCHAR(128) NOT NULL,
  `reserved_high` BIGINT NOT NULL DEFAULT 0,
  `updated_at` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (`session_id`)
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
  `role` TINYINT NOT NULL DEFAULT 0,       -- 0=member, 2=owner(管理员建房)
  `joined_at` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (`room_id`, `user_id`),
  KEY `idx_user` (`user_id`, `room_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- 演示聊天室（room_id=1001）及 owner alice(uid=1) 的订阅关系。
INSERT IGNORE INTO `room` (`id`, `name`, `description`, `owner_id`, `max_members`) VALUES
(1001, '演示聊天室', '演示用默认聊天室', 1, 0);
INSERT IGNORE INTO `room_member` (`room_id`, `user_id`) VALUES (1001, 1);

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

-- 演示账号（密码均为 123456，存 PBKDF2-HMAC-SHA256 哈希）与默认管理员 admin（密码 123456）
-- 演示账号（密码均为 123456，密码四列均为 PBKDF2-HMAC-SHA256 / 100000 次迭代 / 每用户随机盐）与默认管理员 admin（密码 123456）
INSERT IGNORE INTO `user` (`id`, `account`, `name`, `password_algo`, `password_iterations`, `password_salt`, `password_hash`) VALUES
(1, 'alice', 'Alice', 'pbkdf2_sha256', 100000, '37789f9cbdbb025912981c75253cd266', '981da2b7c029b17fd3c5d12e5b257ef8a870392bcf0f435f9dc3d584120782cb'),
(2, 'bob', 'Bob', 'pbkdf2_sha256', 100000, '980dc6999f12dd66774746e62385a554', '5827adc77e4b184c3e5a8d60d0812a8c7c2444bb465c6e0493c300b976371472'),
(3, 'carol', 'Carol', 'pbkdf2_sha256', 100000, '7fa2c48694c4d918780c2839746cb1eb', 'e4821ee0767d979fe235a40b408b20195a93c871dc2d3c0f1ab682a8afe97d24'),
(4, 'dave', 'Dave', 'pbkdf2_sha256', 100000, '73955818c4be2a54d510903b2b774ae3', '50e7632835a9c0529c5bc9e5626303d327903633d5344a98e11fc817f0e15dcc'),
(5, 'admin', 'Admin', 'pbkdf2_sha256', 100000, '5fcf73870b15e358c1cf889360166eb2', '7ccfeb0be2a2266caf21d5eecab044f414445fd0e9157403a2976391588a7d00');
