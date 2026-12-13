#include <gtest/gtest.h>

#include <algorithm>
#include <string>
#include <string_view>
#include <vector>

#include "sql/message_sql.h"
#include "sql/session_sql.h"
#include "sql/user_session_state_sql.h"
#include "sql/user_sql.h"

namespace {

long CountFields(std::string_view cols) {
    if (cols.empty()) return 0;
    return std::count(cols.begin(), cols.end(), ',') + 1;
}

}  // namespace

TEST(MessageSql, ColsMatchColCount) {
    EXPECT_EQ(CountFields(zvcast::sql::message::kCols),
              static_cast<long>(zvcast::sql::message::kColCount));
}

TEST(MessageSql, InsertUsesColsAndQuotes) {
    const auto sql = zvcast::sql::message::Insert(
        {"s1", 3, 9, "text", "{\"t\":\"x\"}", 100, "c1"});
    EXPECT_NE(sql.find("INSERT INTO message ("), std::string::npos);
    EXPECT_NE(sql.find(std::string(zvcast::sql::message::kCols)),
              std::string::npos);
    EXPECT_NE(sql.find("'s1'"), std::string::npos);
    EXPECT_NE(sql.find("'text'"), std::string::npos);
    EXPECT_NE(sql.find("'c1'"), std::string::npos);
}

TEST(MessageSql, InsertManyJoinsRows) {
    const std::vector<zvcast::sql::message::InsertRow> rows = {
        {"s1", 1, 1, "text", "{}", 1, "a"},
        {"s1", 2, 1, "text", "{}", 2, "b"},
        {"s1", 3, 1, "text", "{}", 3, "c"},
    };
    const auto sql = zvcast::sql::message::InsertMany(rows, 0, 3);
    EXPECT_EQ(std::count(sql.begin(), sql.end(), '('), 4);
    EXPECT_NE(sql.find("), ("), std::string::npos);
    EXPECT_EQ(zvcast::sql::message::InsertMany(rows, 3, 1), "");
}

TEST(MessageSql, MaxBatchSizeIsBounded) {
    EXPECT_EQ(zvcast::sql::message::kMaxInsertRows, 32u);
}

TEST(MessageSql, ListAndSelectEmbedCols) {
    const auto before = zvcast::sql::message::ListBefore("s1", 8, 20);
    const auto latest = zvcast::sql::message::ListLatest("s1", 20);
    const auto by_pk = zvcast::sql::message::SelectByPk("s1", 8);
    EXPECT_NE(before.find(std::string(zvcast::sql::message::kCols)),
              std::string::npos);
    EXPECT_NE(latest.find(std::string(zvcast::sql::message::kCols)),
              std::string::npos);
    EXPECT_NE(by_pk.find("content_json"), std::string::npos);
}

TEST(SessionSql, UpsertUsesGreatest) {
    const auto single =
        zvcast::sql::session::UpsertSingle("single:1:2", 1, 2, 9);
    EXPECT_NE(single.find(std::string(zvcast::sql::session::kCols)),
              std::string::npos);
    EXPECT_NE(single.find("GREATEST"), std::string::npos);
}

TEST(UserSql, StatementsShareColLists) {
    const auto insert = zvcast::sql::user::Insert("alice", "Alice", "hash");
    const auto by_account = zvcast::sql::user::SelectByAccount("alice");
    EXPECT_NE(insert.find(std::string(zvcast::sql::user::kInsertCols)),
              std::string::npos);
    EXPECT_NE(by_account.find(std::string(zvcast::sql::user::kSelectCols)),
              std::string::npos);
    EXPECT_NE(insert.find("'alice'"), std::string::npos);
}

TEST(UserSessionStateSql, UpsertUsesGreatest) {
    const auto sql = zvcast::sql::user_session_state::UpsertReadSeq(1, "s1", 4);
    EXPECT_NE(sql.find("GREATEST"), std::string::npos);
    EXPECT_NE(sql.find("'s1'"), std::string::npos);
}

