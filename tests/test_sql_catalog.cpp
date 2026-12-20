#include <gtest/gtest.h>

#include <algorithm>
#include <string>
#include <string_view>
#include <vector>

#include "sql/message_sql.h"
#include "sql/session_sql.h"
#include "sql/user_message_hidden_sql.h"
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

TEST(MessageSql, ListAfterDescAndBatch) {
    const auto one = zvcast::sql::message::ListAfterDesc("single:1:2", 7, 51);
    EXPECT_NE(one.find("msg_seq>7"), std::string::npos);
    EXPECT_NE(one.find("ORDER BY msg_seq DESC LIMIT 51"), std::string::npos);
    EXPECT_NE(one.find("'single:1:2'"), std::string::npos);

    const std::vector<std::pair<std::string, int64_t>> queries = {
        {"single:1:2", 3}, {"single:1:4", 0}};
    const auto batch = zvcast::sql::message::ListAfterBatch(queries, 11);
    EXPECT_NE(batch.find("session_id IN ('single:1:2', 'single:1:4')"),
              std::string::npos);
    EXPECT_NE(batch.find("msg_seq>0"), std::string::npos);  // 最小 cursor 下界
    EXPECT_NE(batch.find("ORDER BY session_id, msg_seq DESC"),
              std::string::npos);
    EXPECT_EQ(zvcast::sql::message::ListAfterBatch({}, 11), "");
}

TEST(MessageSql, RecalledColumnAndUpsert) {
    const auto upsert = zvcast::sql::message::UpsertRecalled(
        "single:1:2", 7, 1, "text", 1000, "c1");
    EXPECT_NE(upsert.find("INSERT INTO message"), std::string::npos);
    EXPECT_NE(upsert.find("'', 1000, 'c1', 1)"), std::string::npos);
    EXPECT_NE(upsert.find("ON DUPLICATE KEY UPDATE content_json='', recalled=1"),
              std::string::npos);
    const auto full = zvcast::sql::message::SelectFullByPk("single:1:2", 7);
    EXPECT_NE(full.find("recalled"), std::string::npos);
}

TEST(UserMessageHiddenSql, InsertIgnoreAndList) {
    const auto ins =
        zvcast::sql::user_message_hidden::InsertIgnore(3, "single:1:2", 7);
    EXPECT_NE(ins.find("INSERT IGNORE INTO user_message_hidden"),
              std::string::npos);
    EXPECT_NE(ins.find("3, 'single:1:2', 7"), std::string::npos);
    const auto list = zvcast::sql::user_message_hidden::ListByUser(3);
    EXPECT_NE(list.find("WHERE user_id=3"), std::string::npos);
    EXPECT_NE(list.find("msg_seq"), std::string::npos);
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

TEST(UserSessionStateSql, ListReadSeqsByUser) {
    const auto sql = zvcast::sql::user_session_state::ListReadSeqs(9);
    EXPECT_NE(sql.find("session_id, read_seq"), std::string::npos);
    EXPECT_NE(sql.find("user_id=9"), std::string::npos);
}

