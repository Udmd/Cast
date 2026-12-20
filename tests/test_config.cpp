// 配置加载健壮性单元测试:
//   - http_port / comet_grpc_port 缺省推导(未显式配置时 = listen_port+1 / +100)
//   - 显式配置时以配置为准
//   - 非法整数值回退默认而不崩溃
#include <atomic>
#include <cstdio>
#include <fstream>
#include <string>

#include "config.h"
#include "fmt.h"

#include <gtest/gtest.h>

using namespace zvcast;

namespace {

// 写一个临时配置文件,返回其路径。测试结束后由调用方删除。
std::string WriteTempConfig(const std::string& content) {
    static std::atomic<int> counter{0};
    std::string path = fmt::format("/tmp/zvcast_test_config_{}.conf",
                                   counter.fetch_add(1));
    std::ofstream out(path);
    out << content;
    out.close();
    return path;
}

}  // namespace

TEST(Config, HttpPortDerivedFromListenPort) {
    std::string path = WriteTempConfig("listen_port=9500\n");
    Config cfg = LoadConfig(path);
    EXPECT_EQ(cfg.listen_port, 9500);
    EXPECT_EQ(cfg.http_port, 9501);        // 9500 + 1
    EXPECT_EQ(cfg.comet_grpc_port, 9600);  // 9500 + 100
    std::remove(path.c_str());
}

TEST(Config, ExplicitHttpPortNotOverridden) {
    std::string path = WriteTempConfig("listen_port=9500\nhttp_port=8888\n");
    Config cfg = LoadConfig(path);
    EXPECT_EQ(cfg.listen_port, 9500);
    EXPECT_EQ(cfg.http_port, 8888);  // 显式值,不应被 9501 覆盖
    std::remove(path.c_str());
}

TEST(Config, HttpPortBeforeListenPortPreserved) {
    // 回归:旧实现依赖 key 出现顺序,这里把 http_port 放在 listen_port 之前
    std::string path = WriteTempConfig("http_port=8888\nlisten_port=9500\n");
    Config cfg = LoadConfig(path);
    EXPECT_EQ(cfg.http_port, 8888);
    std::remove(path.c_str());
}

TEST(Config, InvalidIntFallsBackWithoutThrow) {
    std::string path =
        WriteTempConfig("redis_port=not_a_number\nmysql_port=3307\n");
    Config cfg;
    EXPECT_NO_THROW(cfg = LoadConfig(path));
    EXPECT_EQ(cfg.redis_port, 6379);  // 脏值回退默认
    EXPECT_EQ(cfg.mysql_port, 3307);  // 合法值正常解析
    std::remove(path.c_str());
}

TEST(Config, MissingFileReturnsDefaults) {
    Config cfg = LoadConfig("/tmp/definitely_not_exist_zvcast.conf");
    EXPECT_EQ(cfg.listen_port, 9000);
    EXPECT_EQ(cfg.http_port, 9001);  // 9000 + 1
}

TEST(Config, CommentsAndBlankLinesIgnored) {
    std::string path = WriteTempConfig(
        "# 这是一行注释\n"
        "\n"
        "   \n"  // 仅空白的行(Trim 后为空)
        "listen_port=9500\n"
        "# redis_port=1111 (注释掉的配置不应生效)\n"
        "redis_host=127.0.0.9\n"
        "\n");
    Config cfg = LoadConfig(path);
    EXPECT_EQ(cfg.listen_port, 9500);
    EXPECT_EQ(cfg.redis_host, "127.0.0.9");
    EXPECT_EQ(cfg.redis_port, 6379);  // 被注释掉,保持默认
    std::remove(path.c_str());
}

TEST(Config, UnknownKeysIgnored) {
    std::string path = WriteTempConfig(
        "totally_unknown_key=some_value\n"
        "listen_port=9700\n"
        "another_unknown=42\n"
        "mysql_port=3310\n");
    Config cfg;
    EXPECT_NO_THROW(cfg = LoadConfig(path));
    EXPECT_EQ(cfg.listen_port, 9700);
    EXPECT_EQ(cfg.mysql_port, 3310);
    std::remove(path.c_str());
}

TEST(Config, ValueContainingEqualsKept) {
    // config.cpp 使用 line.find('=')(首个等号)切分 key/value,
    // 因此 value 中允许再出现 '='(如密码含 '=')。
    std::string path = WriteTempConfig(
        "redis_password=p=ss=word\n"
        "mysql_password==leading-eq\n");
    Config cfg = LoadConfig(path);
    EXPECT_EQ(cfg.redis_password, "p=ss=word");
    EXPECT_EQ(cfg.mysql_password,
              "=leading-eq");  // 首个 '=' 为分隔符,value 以 '=' 开头
    std::remove(path.c_str());
}

TEST(Config, SurroundingWhitespaceTrimmed) {
    std::string path = WriteTempConfig(
        "   listen_port =  9800  \n"
        "\tredis_host\t=\t10.0.0.1\t\n");
    Config cfg = LoadConfig(path);
    EXPECT_EQ(cfg.listen_port, 9800);
    EXPECT_EQ(cfg.redis_host, "10.0.0.1");
    std::remove(path.c_str());
}


TEST(Config, BaseDefaults) {
    Config cfg = LoadConfig("/nonexistent/zvcast_base_defaults.conf");
    EXPECT_EQ(cfg.kafka_push_topic, "push_to_comet");
    EXPECT_EQ(cfg.kafka_consumer_group, "zvcast_group");
    EXPECT_EQ(cfg.logic_grpc_target, "127.0.0.1:9100");
    EXPECT_TRUE(cfg.comet_targets.empty());
    EXPECT_EQ(cfg.job_max_batch, 32);
}

TEST(Config, SyncOptionsParsed) {
    Config defaults = LoadConfig("/nonexistent/zvcast_sync_defaults.conf");
    EXPECT_EQ(defaults.sync_max_messages, 100);
    EXPECT_EQ(defaults.hot_window_max_messages, 500);
    std::string path = WriteTempConfig(
        "sync_max_messages=20\nhot_window_max_messages=120\n");
    Config cfg = LoadConfig(path);
    EXPECT_EQ(cfg.sync_max_messages, 20);
    EXPECT_EQ(cfg.hot_window_max_messages, 120);
    std::remove(path.c_str());
}

TEST(Config, RecallOptionsParsed) {
    Config defaults = LoadConfig("/nonexistent/zvcast_recall_defaults.conf");
    EXPECT_EQ(defaults.recall_window_sec, 120);
    EXPECT_TRUE(defaults.admin_user_ids.empty());
    EXPECT_EQ(defaults.admin_accounts, "admin");
    std::string path = WriteTempConfig(
        "recall_window_sec=5\nadmin_user_ids=1, 7\nadmin_accounts=root,ops\n");
    Config cfg = LoadConfig(path);
    EXPECT_EQ(cfg.recall_window_sec, 5);
    EXPECT_EQ(cfg.admin_user_ids, "1, 7");
    EXPECT_EQ(cfg.admin_accounts, "root,ops");
    std::remove(path.c_str());
}

TEST(Config, CometAndJobKeysParsed) {
    std::string path = WriteTempConfig(
        "comet_id=comet-7\n"
        "comet_targets=comet-7=127.0.0.1:9305\n"
        "comet_ws_loops=3\n"
        "job_max_batch=1\n"
        "kafka_compression=lz4\n");
    Config cfg = LoadConfig(path);
    EXPECT_EQ(cfg.comet_id, "comet-7");
    EXPECT_EQ(cfg.comet_targets, "comet-7=127.0.0.1:9305");
    EXPECT_EQ(cfg.comet_ws_loops, 3);
    EXPECT_EQ(cfg.job_max_batch, 1);
    EXPECT_EQ(cfg.kafka_compression, "lz4");
    std::remove(path.c_str());
}
