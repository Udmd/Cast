// 日志脱敏工具单元测试:确保记录 token 时不泄露完整凭证。
#include <string>

#include <gtest/gtest.h>
#include "logging.h"

using namespace zvcast;

TEST(Logging, RedactTokenKeepsPrefix) {
    // 默认保留前 6 位
    EXPECT_EQ(RedactToken("1a6e36791cfe71044eadedafce089fbb"), "1a6e36...");
    // 自定义保留位数
    EXPECT_EQ(RedactToken("abcdefghij", 3), "abc...");
}

TEST(Logging, RedactTokenShortAndEmpty) {
    EXPECT_EQ(RedactToken(""), "");           // 空串原样
    EXPECT_EQ(RedactToken("short"), "***");   // 长度<=keep(6) 全部隐藏
    EXPECT_EQ(RedactToken("123456"), "***");  // 恰好等于 keep 也隐藏
}
