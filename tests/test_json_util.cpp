#include "json_util.h"

#include <gtest/gtest.h>

using zvcast::JsonDoc;
using zvcast::JsonDump;
using zvcast::JsonEscape;
using zvcast::JsonGetInt64;
using zvcast::JsonGetInt64Loose;
using zvcast::JsonGetObj;
using zvcast::JsonGetString;
using zvcast::JsonHas;
using zvcast::JsonObj;
using zvcast::JsonParse;
using zvcast::JsonPutI64;
using zvcast::JsonPutStr;
using zvcast::JsonVal;

TEST(JsonUtil, EscapeControlCharsAndQuotes) {
    EXPECT_EQ(JsonEscape("a\"b\\c"), "a\\\"b\\\\c");
    EXPECT_EQ(JsonEscape("line\n"), "line\\n");
}

TEST(JsonUtil, ParseScalarsKeepNested) {
    JsonDoc d;
    EXPECT_TRUE(JsonParse(
        R"({"type":"single_chat","to_user_id":123,"extra":{"k":1}})", &d));
    EXPECT_TRUE(d.IsObject());
    std::string type;
    EXPECT_TRUE(JsonGetString(d, "type", &type));
    EXPECT_EQ(type, "single_chat");
    int64_t uid = 0;
    EXPECT_TRUE(JsonGetInt64(d, "to_user_id", &uid));
    EXPECT_EQ(uid, 123);
    EXPECT_TRUE(JsonHas(d, "extra"));
}

TEST(JsonUtil, StringIntCompatAndOverflowRejected) {
    JsonDoc d;
    EXPECT_TRUE(JsonParse(R"({"to_user_id":"321","big":18446744073709551615})", &d));
    int64_t uid = 0;
    EXPECT_TRUE(JsonGetInt64Loose(d, "to_user_id", &uid));
    EXPECT_EQ(uid, 321);
    int64_t big = 1;
    EXPECT_FALSE(JsonGetInt64(d, "big", &big));
    EXPECT_FALSE(JsonGetInt64Loose(d, "big", &big));
}

TEST(JsonUtil, PutThenDumpRoundTrip) {
    JsonDoc d;
    EXPECT_TRUE(JsonParse(R"({"type":"x"})", &d));
    JsonPutStr(&d, "msg_id", "m1");
    JsonPutI64(&d, "create_time", 9);
    JsonDoc round;
    EXPECT_TRUE(JsonParse(JsonDump(d), &round));
    std::string msg_id;
    int64_t ts = 0;
    EXPECT_TRUE(JsonGetString(round, "msg_id", &msg_id));
    EXPECT_EQ(msg_id, "m1");
    EXPECT_TRUE(JsonGetInt64(round, "create_time", &ts));
    EXPECT_EQ(ts, 9);
}

TEST(JsonUtil, RejectInvalidJson) {
    JsonDoc d;
    EXPECT_FALSE(JsonParse("not-json", &d));
    EXPECT_TRUE(JsonParse("[]", &d));
    EXPECT_TRUE(d.IsArray());
    EXPECT_TRUE(JsonParse("null", &d));
    EXPECT_TRUE(d.IsNull());
}

TEST(JsonUtil, DefaultAndMovedFromAreNullWithoutDummyNode) {
    JsonVal empty;
    EXPECT_TRUE(empty.IsNull());
    EXPECT_EQ(JsonDump(empty), "null");
    JsonVal obj = JsonVal::Object();
    JsonVal taken = std::move(obj);
    EXPECT_TRUE(obj.IsNull());
    EXPECT_TRUE(taken.IsObject());
    EXPECT_FALSE(JsonHas(empty, "x"));
    EXPECT_FALSE(JsonGetInt64(empty, "x", nullptr));
}

TEST(JsonUtil, JsonObjBuildsObject) {
    JsonObj o;
    o.Str("token", "abc").I64("user_id", 7).Bool("ok", true);
    JsonDoc d;
    EXPECT_TRUE(JsonParse(o.Dump(), &d));
    std::string token;
    int64_t uid = 0;
    EXPECT_TRUE(JsonGetString(d, "token", &token));
    EXPECT_EQ(token, "abc");
    EXPECT_TRUE(JsonGetInt64(d, "user_id", &uid));
    EXPECT_EQ(uid, 7);
}

TEST(JsonUtil, JsonObjArrayAndNestedPut) {
    using zvcast::JsonPutVal;
    JsonObj o;
    auto items = o.Arr("items");
    JsonVal entry = JsonVal::Object();
    JsonPutStr(&entry, "id", "a");
    items.PushBack(entry);
    JsonVal content = JsonVal::Object();
    JsonPutStr(&content, "text", "hi");
    JsonPutVal(&o.Raw(), "content", content);

    JsonDoc d;
    ASSERT_TRUE(JsonParse(o.Dump(), &d));
    JsonVal nested;
    ASSERT_TRUE(JsonGetObj(d, "content", &nested));
    std::string text;
    EXPECT_TRUE(JsonGetString(nested, "text", &text));
    EXPECT_EQ(text, "hi");
    EXPECT_NE(o.Dump().find(R"("items":[{"id":"a"}])"), std::string::npos);
}

TEST(JsonUtil, EnrichPushJsonSplicesWithoutFullParse) {
    using zvcast::EnrichPushJson;
    using zvcast::JsonGetInt64;
    using zvcast::JsonGetString;
    const std::string out = EnrichPushJson(
        R"({"type":"single_chat","to_user_id":2})", "s-1", 3, 9, 1, "c1");
    JsonDoc d;
    ASSERT_TRUE(JsonParse(out, &d));
    std::string msg_id;
    EXPECT_TRUE(JsonGetString(d, "msg_id", &msg_id));
    EXPECT_EQ(msg_id, "s-1");
    int64_t seq = 0;
    EXPECT_TRUE(JsonGetInt64(d, "msg_seq", &seq));
    EXPECT_EQ(seq, 3);
    std::string type;
    EXPECT_TRUE(JsonGetString(d, "type", &type));
    EXPECT_EQ(type, "single_chat");
}

TEST(JsonUtil, EnrichPushJsonFallsBackOnExistingKeys) {
    using zvcast::EnrichPushJson;
    const std::string out = EnrichPushJson(
        R"({"msg_id":"old","type":"x"})", "new", 2, 1, 8, "");
    JsonDoc d;
    ASSERT_TRUE(JsonParse(out, &d));
    std::string msg_id;
    EXPECT_TRUE(JsonGetString(d, "msg_id", &msg_id));
    EXPECT_EQ(msg_id, "new");
}
