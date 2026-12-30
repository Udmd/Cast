#include "config.h"

#include <cctype>
#include <fstream>
#include <sstream>

#include "logging.h"

namespace zvcast {

static void Trim(std::string& s) {
    size_t start = s.find_first_not_of(" \t\r\n");
    size_t end = s.find_last_not_of(" \t\r\n");
    if (start == std::string::npos || end == std::string::npos) {
        s.clear();
    } else {
        s = s.substr(start, end - start + 1);
    }
}

// 既支持数字 0-5，也支持 TRACE/DEBUG/INFO/WARN/ERROR/FATAL（大小写不敏感）。
// 非法值回退默认并告警，避免脏配置导致进程起不来。
static int ParseLogLevelOr(const std::string& value, int default_value) {
    std::string v;
    v.reserve(value.size());
    for (char c : value) v.push_back(static_cast<char>(::toupper(c)));
    if (v == "TRACE") return 0;
    if (v == "DEBUG") return 1;
    if (v == "INFO") return 2;
    if (v == "WARN" || v == "WARNING") return 3;
    if (v == "ERROR") return 4;
    if (v == "FATAL") return 5;
    try {
        int n = std::stoi(v);
        if (n >= 0 && n <= 5) return n;
    } catch (const std::exception&) {
    }
    LOG_WARN("LoadConfig: invalid log_level '{}', fallback to {}", value,
             default_value);
    return default_value;
}

// 整段都必须是数字：stoi("9000abc") 会得到 9000，这里用 idx 拦住尾部垃圾。
static int ParseIntOr(const std::string& key, const std::string& value,
                      int default_value) {
    try {
        size_t idx = 0;
        int result = std::stoi(value, &idx);
        if (idx != value.size()) {
            LOG_WARN(
                "LoadConfig: invalid integer for key '{}', value='{}', fallback "
                "to default {}",
                key, value, default_value);
            return default_value;
        }
        return result;
    } catch (const std::exception&) {
        LOG_WARN(
            "LoadConfig: invalid integer for key '{}', value='{}', fallback to "
            "default {}",
            key, value, default_value);
        return default_value;
    }
}

static int64_t ParseInt64Or(const std::string& key, const std::string& value,
                           int64_t default_value) {
    try {
        size_t idx = 0;
        long long result = std::stoll(value, &idx);
        if (idx != value.size()) {
            LOG_WARN(
                "LoadConfig: invalid integer for key '{}', value='{}', fallback "
                "to default {}",
                key, value, default_value);
            return default_value;
        }
        return static_cast<int64_t>(result);
    } catch (const std::exception&) {
        LOG_WARN(
            "LoadConfig: invalid integer for key '{}', value='{}', fallback to "
            "default {}",
            key, value, default_value);
        return default_value;
    }
}

static bool ParseBoolOr(const std::string& key, const std::string& value,
                        bool default_value) {
    std::string v(value);
    for (char& c : v) {
        c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
    }
    if (v == "1" || v == "true" || v == "yes" || v == "on") return true;
    if (v == "0" || v == "false" || v == "no" || v == "off") return false;
    LOG_WARN(
        "LoadConfig: invalid boolean for key '{}', value='{}', fallback to {}",
        key, value, default_value ? "true" : "false");
    return default_value;
}

Config LoadConfig(const std::string& path) {
    Config cfg;  // 默认值全部在 Config 成员初始化里

    std::ifstream fin(path);
    if (!fin) {
        LOG_ERROR("LoadConfig open file failed: {}, use defaults", path);
        return cfg;
    }

    // 只有未在文件中出现时，才按最终 listen_port 推导 http_port / comet_grpc_port。
    bool http_port_set = false;
    bool comet_grpc_port_set = false;

    std::string line;
    while (std::getline(fin, line)) {
        Trim(line);
        if (line.empty() || line[0] == '#') continue;
        auto pos = line.find('=');  // 只切第一个 '='，密码里可以再含 '='
        if (pos == std::string::npos) continue;
        std::string key = line.substr(0, pos);
        std::string value = line.substr(pos + 1);
        Trim(key);
        Trim(value);
        auto as_int = [&](int def) { return ParseIntOr(key, value, def); };

        // ---- 监听 ----
        if (key == "listen_addr")
            cfg.listen_addr = value;
        else if (key == "listen_port")
            cfg.listen_port = as_int(cfg.listen_port);
        else if (key == "http_port") {
            cfg.http_port = as_int(cfg.http_port);
            http_port_set = true;
        } else if (key == "logic_grpc_target")
            cfg.logic_grpc_target = value;
        else if (key == "rpc_protocol")
            cfg.rpc_protocol = value;
        else if (key == "etcd_endpoints")
            cfg.etcd_endpoints = value;
        else if (key == "naming_prefix")
            cfg.naming_prefix = value;
        else if (key == "advertise_host")
            cfg.advertise_host = value;
        else if (key == "instance_id")
            cfg.instance_id = value;
        else if (key == "registry_strict")
            cfg.registry_strict =
                ParseBoolOr(key, value, cfg.registry_strict);
        else if (key == "logic_id")
            cfg.logic_id = value;
        else if (key == "logic_refresh_ms")
            cfg.logic_refresh_ms = as_int(cfg.logic_refresh_ms);
        else if (key == "etcd_lease_ttl_sec")
            cfg.etcd_lease_ttl_sec = as_int(cfg.etcd_lease_ttl_sec);
        else if (key == "etcd_keepalive_ms")
            cfg.etcd_keepalive_ms = as_int(cfg.etcd_keepalive_ms);
        else if (key == "etcd_request_timeout_ms")
            cfg.etcd_request_timeout_ms =
                as_int(cfg.etcd_request_timeout_ms);
        else if (key == "presence_lease_sec")
            cfg.presence_lease_sec = as_int(cfg.presence_lease_sec);
        else if (key == "presence_heartbeat_ms")
            cfg.presence_heartbeat_ms = as_int(cfg.presence_heartbeat_ms);
        else if (key == "presence_renew_batch")
            cfg.presence_renew_batch = as_int(cfg.presence_renew_batch);
        else if (key == "route_cache_ttl_ms")
            cfg.route_cache_ttl_ms = as_int(cfg.route_cache_ttl_ms);

        // ---- Kafka ----
        else if (key == "kafka_brokers")
            cfg.kafka_brokers = value;
        else if (key == "kafka_push_topic")
            cfg.kafka_push_topic = value;
        else if (key == "kafka_broadcast_topic")
            cfg.kafka_broadcast_topic = value;
        else if (key == "kafka_consumer_group")
            cfg.kafka_consumer_group = value;
        else if (key == "kafka_compression")
            cfg.kafka_compression = value;

        // ---- Redis ----
        else if (key == "redis_host")
            cfg.redis_host = value;
        else if (key == "redis_port")
            cfg.redis_port = as_int(cfg.redis_port);
        else if (key == "redis_password")
            cfg.redis_password = value;
        else if (key == "redis_db")
            cfg.redis_db = as_int(cfg.redis_db);
        else if (key == "redis_cluster_nodes")
            cfg.redis_cluster_nodes = value;
        else if (key == "redis_rw_timeout_ms")
            cfg.redis_rw_timeout_ms = as_int(cfg.redis_rw_timeout_ms);

        // ---- MySQL ----
        else if (key == "mysql_host")
            cfg.mysql_host = value;
        else if (key == "mysql_port")
            cfg.mysql_port = as_int(cfg.mysql_port);
        else if (key == "mysql_user")
            cfg.mysql_user = value;
        else if (key == "mysql_password")
            cfg.mysql_password = value;
        else if (key == "mysql_db")
            cfg.mysql_db = value;

        // ---- Comet / Job ----
        else if (key == "comet_id")
            cfg.comet_id = value;
        else if (key == "comet_targets")
            cfg.comet_targets = value;
        else if (key == "comet_grpc_port") {
            cfg.comet_grpc_port = as_int(cfg.comet_grpc_port);
            comet_grpc_port_set = true;
        } else if (key == "comet_ws_loops")
            cfg.comet_ws_loops = as_int(cfg.comet_ws_loops);
        else if (key == "job_max_batch")
            cfg.job_max_batch = as_int(cfg.job_max_batch);

        // ---- HTTP / 线程 / 日志 ----
        else if (key == "http_max_concurrency")
            cfg.http_max_concurrency = as_int(cfg.http_max_concurrency);
        else if (key == "group_max_members")
            cfg.group_max_members = as_int(cfg.group_max_members);
        else if (key == "group_member_cache_ms")
            cfg.group_member_cache_ms = as_int(cfg.group_member_cache_ms);
        else if (key == "room_fanout_broadcast")
            cfg.room_fanout_broadcast = ParseBoolOr(
                key, value, cfg.room_fanout_broadcast);
        else if (key == "room_cache_ttl_ms")
            cfg.room_cache_ttl_ms = as_int(cfg.room_cache_ttl_ms);
        else if (key == "seq_lease_batch")
            cfg.seq_lease_batch = as_int(cfg.seq_lease_batch);
        else if (key == "idemp_pending_ttl_sec")
            cfg.idemp_pending_ttl_sec = as_int(cfg.idemp_pending_ttl_sec);
        else if (key == "idemp_done_ttl_sec")
            cfg.idemp_done_ttl_sec = as_int(cfg.idemp_done_ttl_sec);
        else if (key == "recall_window_sec")
            cfg.recall_window_sec = as_int(cfg.recall_window_sec);
        else if (key == "admin_user_ids")
            cfg.admin_user_ids = value;
        else if (key == "admin_accounts")
            cfg.admin_accounts = value;
        else if (key == "admin_account")
            cfg.admin_account = value;
        else if (key == "admin_password_hash")
            cfg.admin_password_hash = value;
        else if (key == "admin_user_id")
            cfg.admin_user_id = ParseInt64Or(key, value, cfg.admin_user_id);
        else if (key == "sync_max_messages")
            cfg.sync_max_messages = as_int(cfg.sync_max_messages);
        else if (key == "hot_window_max_messages")
            cfg.hot_window_max_messages = as_int(cfg.hot_window_max_messages);
        else if (key == "session_recent_keep")
            cfg.session_recent_keep = as_int(cfg.session_recent_keep);
        else if (key == "poller_threads")
            cfg.poller_threads = as_int(cfg.poller_threads);
        else if (key == "handler_threads")
            cfg.handler_threads = as_int(cfg.handler_threads);
        else if (key == "compute_threads")
            cfg.compute_threads = as_int(cfg.compute_threads);
        else if (key == "password_hash_algorithm")
            cfg.password_hash_algorithm = value;
        else if (key == "password_pbkdf2_iterations")
            cfg.password_pbkdf2_iterations =
                as_int(cfg.password_pbkdf2_iterations);
        else if (key == "rate_limit_enabled")
            cfg.rate_limit_enabled =
                ParseBoolOr(key, value, cfg.rate_limit_enabled);
        else if (key == "rate_limit_redis_global")
            cfg.rate_limit_redis_global =
                ParseBoolOr(key, value, cfg.rate_limit_redis_global);
        else if (key == "rate_limit_rules")
            cfg.rate_limit_rules = value;
        else if (key == "login_fail_max")
            cfg.login_fail_max = as_int(cfg.login_fail_max);
        else if (key == "login_lock_seconds")
            cfg.login_lock_seconds = as_int(cfg.login_lock_seconds);
        else if (key == "trusted_proxies")
            cfg.trusted_proxies = value;
        else if (key == "ws_handshake_per_ip_rate")
            cfg.ws_handshake_per_ip_rate = value;
        else if (key == "send_rate_per_user")
            cfg.send_rate_per_user = value;
        else if (key == "send_rate_per_room")
            cfg.send_rate_per_room = value;
        else if (key == "ws_ticket_secret")
            cfg.ws_ticket_secret = value;
        else if (key == "ws_ticket_ttl_sec")
            cfg.ws_ticket_ttl_sec = as_int(cfg.ws_ticket_ttl_sec);
        else if (key == "ws_ticket_required")
            cfg.ws_ticket_required =
                ParseBoolOr(key, value, cfg.ws_ticket_required);
        else if (key == "cors_allow_origin")
            cfg.cors_allow_origin = value;
        else if (key == "log_level")
            cfg.log_level = ParseLogLevelOr(value, cfg.log_level);
        else {
            LOG_WARN("LoadConfig: unknown config key '{}' ignored", key);
        }
    }

    if (!http_port_set) {
        cfg.http_port = cfg.listen_port + 1;
    }
    if (!comet_grpc_port_set) {
        cfg.comet_grpc_port = cfg.listen_port + 100;
    }

    return cfg;
}

}  // namespace zvcast
