// MySQL 单元格取值：TEXT 列（BLOB 类型）也要能读出字符串。
#include <string>

#include <gtest/gtest.h>

#include "wf_mysql.h"

using zvcast::CellStr;

TEST(WfMysql, CellStrReadsVarchar) {
    const std::string s = "single:1:2";
    protocol::MySQLCell cell(s.data(), s.size(), MYSQL_TYPE_VAR_STRING);
    EXPECT_EQ(CellStr(cell), s);
}

// 回归：message.content_json 是 TEXT，as_string() 对 BLOB 返回空串，
// 历史接口的 content 曾因此全部为空。
TEST(WfMysql, CellStrReadsTextColumn) {
    const std::string s = R"({"type":"single_chat","content":"你好"})";
    protocol::MySQLCell cell(s.data(), s.size(), MYSQL_TYPE_BLOB);
    EXPECT_EQ(CellStr(cell), s);
}

TEST(WfMysql, CellStrNullIsEmpty) {
    protocol::MySQLCell cell(nullptr, 0, MYSQL_TYPE_NULL);
    EXPECT_EQ(CellStr(cell), "");
}
