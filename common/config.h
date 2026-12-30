#pragma once

#include <cstdint>
#include <string>

namespace zvcast {

// 全进程共用的 key=value 文本配置。默认值写在成员上，LoadConfig 只覆盖文件里出现的项。
// http_port / comet_grpc_port 未写时，按最终 listen_port 推导（+1 / +100）。
//
// 基础版：每种进程一个实例，地址全部写在 conf 里（没有 etcd）。
struct Config {
    // ---- 监听 ----
    std::string listen_addr{"0.0.0.0"};  // Comet WS / Logic RPC 绑定地址
    int listen_port{9000};               // 主监听端口（Comet=WS，Logic=RPC）
    int http_port{9001};                 // Logic HTTP；未配置则 listen_port+1
    std::string logic_grpc_target{"127.0.0.1:9100"};  // Comet 连 Logic 的地址
    std::string rpc_protocol{"srpc"};  // Comet → Logic 协议（当前 srpc）

    // ---- 服务发现（etcd v3 HTTP/JSON）----
    // etcd_endpoints 为空时退回静态配置（Comet 读 logic_grpc_target，Job 读 comet_targets）。
    std::string etcd_endpoints;          // 逗号分隔 host:port / http://host:port
    std::string naming_prefix{"/zvcast"};
    std::string advertise_host{"127.0.0.1"};  // 注册到 etcd 的对外可达地址
    std::string instance_id;  // 进程唯一 owner；空 = 启动时自动生成
    bool registry_strict{true};  // true=注册失败拒绝启动，运行期租约丢失退出
    std::string logic_id{"logic-1"};  // Logic 注册到 {prefix}/logic/{logic_id}
    int logic_refresh_ms{5000};  // Comet/Job 后台刷新发现列表间隔
    int etcd_lease_ttl_sec{10};
    int etcd_keepalive_ms{3000};
    int etcd_request_timeout_ms{2000};

    // ---- 在线租约 / 心跳（fencing + presence）----
    int presence_lease_sec{30};       // route/room 路由租约
    int presence_heartbeat_ms{10000}; // Comet 心跳周期
    int presence_renew_batch{1024};   // Comet 每批 RenewPresence 连接数
    int route_cache_ttl_ms{1000};     // 路由缓存 TTL，必须远小于租约
    int room_cache_ttl_ms{1000};      // 房间节点缓存 TTL

    // ---- Kafka ----
    std::string kafka_brokers{"127.0.0.1:9092"};  // host:port,host:port
    std::string kafka_push_topic{"push_to_comet"};  // 聊天消息 topic
    std::string kafka_broadcast_topic{"broadcast_task"};  // 广播第三路 topic
    std::string kafka_consumer_group{"zvcast_group"};  // 基名；Job 再拼 _push/_persist
    std::string kafka_compression{"none"};  // none / lz4 / snappy / gzip / zstd

    // ---- Redis（单机）----
    std::string redis_host{"127.0.0.1"};
    int redis_port{6379};
    std::string redis_password;  // 空 = 无密码
    int redis_db{0};
    // Redis Cluster 种子节点，逗号分隔 host:port；非空启用原生 Cluster 路由，
    // 此时强制要求 redis_db == 0。
    std::string redis_cluster_nodes;
    int redis_rw_timeout_ms{2000};

    // ---- MySQL ----
    std::string mysql_host{"127.0.0.1"};
    int mysql_port{3306};
    std::string mysql_user{"root"};
    std::string mysql_password;  // 空 = 无密码
    std::string mysql_db{"zvcast"};

    // ---- Comet ----
    std::string comet_id{"comet-1"};
    // Job 用：comet_id → Push 地址，格式 id=host:port,id2=host:port
    std::string comet_targets;
    int comet_grpc_port{9100};  // Comet Push 端口；未配置则 listen_port+100
    int comet_ws_loops{0};      // uWS 事件循环数；0 = hardware_concurrency

    // ---- Job ----
    // 同一 partition 内连续相同 Kafka key 合并进一次回调；1 = 逐条。
    int job_max_batch{32};

    // ---- HTTP ----
    int http_max_concurrency{512};

    // ---- 群聊 ----
    int group_max_members{500};       // 群规模上限，超过建议用聊天室
    int group_member_cache_ms{1000};  // 成员缓存 TTL，上限 1000ms

    // ---- 聊天室房间扇出 ----
    // true=扩散模式（Logic 写 1 条扩散记录，Job 扇出到其余 Comet）；
    // false=兼容定向模式（Logic 读 room:{rid}:nodes 按 comet 逐台产记录）。
    bool room_fanout_broadcast{true};

    // ---- 会话序号号段 ----
    // 每次向 MySQL 预租的会话序号数量；Redis 丢失时最多跳过未用完的号段。
    int seq_lease_batch{100};

    // ---- 消息幂等 ----
    // CLAIMED / PREPARED 状态 TTL；DONE 状态保存 packed 回放 ACK 的 TTL。
    int idemp_pending_ttl_sec{30};
    int idemp_done_ttl_sec{86400};

    // ---- 消息撤回 / 删除 ----
    int recall_window_sec{120};  // 普通用户可撤回时间窗；管理员不受限
    // 管理员：逗号分隔 uid / account（也支持登录时写入 Redis admin:<uid>）
    std::string admin_user_ids;
    std::string admin_accounts{"admin"};

    // ---- 管理员账号与鉴权 ----
    // 管理员登录直接签发 Redis token，不读写 user 表；注册同名账号返回 409。
    std::string admin_account{"admin"};
    // 管理员密码哈希（前端提交的 MD5 十六进制）；默认 admin123 的 MD5。
    std::string admin_password_hash{"0192023a7bbd73250516f069df18b500"};
    int64_t admin_user_id{900000001};

    // ---- /api/sync ----
    // 单个会话一次最多返回的增量条数；超出时 has_more=true，客户端再走 history 翻页。
    int sync_max_messages{100};
    // Redis 热窗口每个会话保留的消息条数（读路径 hot ∪ MySQL 合并）。
    int hot_window_max_messages{500};
    // 近期消息窗口（session:<sid>:recent）按已落盘水位裁剪后保留的条数；<=0 关闭。
    int session_recent_keep{200};

    // ---- 限流与防刷 ----
    bool rate_limit_enabled{true};
    bool rate_limit_redis_global{false};  // true=HTTP 桶走 Redis Lua（多实例全局）
    // HTTP 规则，例：POST /api/login:ip:5/s:10; POST /api/sync:user:20/s:40
    std::string rate_limit_rules{"POST /api/login:ip:20/s:20"};
    int login_fail_max{5};        // 同账号/同 IP 连续失败 N 次锁定
    int login_lock_seconds{300};  // 锁定时长（秒）
    std::string trusted_proxies;  // 逗号分隔 IP/CIDR；仅这些 peer 的 XFF 可信
    std::string ws_handshake_per_ip_rate{"20/s"};
    std::string send_rate_per_user{"50/s"};  // 每用户发言速率
    std::string send_rate_per_room{"100/s"}; // 每会话/房间发言速率

    // ---- WebSocket 短票（/api/ws_ticket + Comet 本地 HMAC 验签）----
    // secret 为空时 IssueWsTicket / VerifyWsTicket 一律失败（安全兜底）；
    // Logic 与 Comet 必须配置同一个非空 secret。
    std::string ws_ticket_secret;
    int ws_ticket_ttl_sec{30};
    bool ws_ticket_required{false};  // true=禁止回退 ?token=，只接受 ?ticket=

    // ---- 密码存储 ----
    // 服务端口令慢哈希策略：算法标识 + 统一迭代次数（登录/注册在 WFGoTask 执行）。
    // 算法支持 pbkdf2_sha256 / pbkdf2_sha512；存储格式 algo$iter$salt$hash。
    std::string password_hash_algorithm{"pbkdf2_sha256"};
    int password_pbkdf2_iterations{100000};

    // ---- workflow 全局线程 ----
    int poller_threads{4};    // 网络轮询
    int handler_threads{64};  // 业务回调
    int compute_threads{0};   // WFGoTask 线程数；0 = 使用默认 4 个

    // ---- 日志 / CORS ----
    // TRACE=0 DEBUG=1 INFO=2 WARN=3 ERROR=4 FATAL(=critical)=5；可写数字或名称。
    int log_level{2};
    std::string cors_allow_origin{"*"};
};

// 简单 key=value 文本配置。缺文件或脏值时回退成员默认值，不抛异常。
Config LoadConfig(const std::string& path);

}  // namespace zvcast
