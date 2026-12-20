// WebSocket 上行业务消息解析单元测试。
#include <cstdint>
#include <limits>
#include <string>

#include <gtest/gtest.h>
#include "websocket_utils.h"

using namespace zvcast;

TEST(Websocket, ParseSingleChat) {
    UpstreamMessageMeta meta;
    EXPECT_TRUE(ParseUpstreamMessage(
        R"({"type":"single_chat","to_user_id":123,"client_msg_id":"c1"})",
        &meta));
    EXPECT_EQ(meta.type, "single_chat");
    EXPECT_EQ(meta.to_user_id, 123);
    EXPECT_EQ(meta.client_msg_id, "c1");
}

TEST(Websocket, ParseStringIntegers) {
    UpstreamMessageMeta meta;
    EXPECT_TRUE(ParseUpstreamMessage(
        R"({"type":"single_chat","to_user_id":"321"})", &meta));
    EXPECT_EQ(meta.to_user_id, 321);
}

TEST(Websocket, ParseRecallFields) {
    UpstreamMessageMeta meta;
    EXPECT_TRUE(ParseUpstreamMessage(
        R"({"type":"recall","session_id":"single:1:2","msg_seq":7,"client_msg_id":"c9"})",
        &meta));
    EXPECT_EQ(meta.type, "recall");
    EXPECT_EQ(meta.session_id, "single:1:2");
    EXPECT_EQ(meta.msg_seq, 7);
    EXPECT_EQ(meta.client_msg_id, "c9");
}

TEST(Websocket, TypeAloneIsValid) {
    UpstreamMessageMeta only_type;
    EXPECT_TRUE(ParseUpstreamMessage(R"({"type":"ping"})", &only_type));
    EXPECT_EQ(only_type.type, "ping");
}

TEST(Websocket, RejectInvalidOrUnroutableJson) {
    UpstreamMessageMeta meta;
    EXPECT_FALSE(ParseUpstreamMessage("not a json", &meta));
    EXPECT_FALSE(ParseUpstreamMessage("{}", &meta));
    EXPECT_FALSE(ParseUpstreamMessage("[]", &meta));
    EXPECT_FALSE(ParseUpstreamMessage("null", &meta));
    EXPECT_FALSE(ParseUpstreamMessage("{}", nullptr));
}

TEST(Websocket, DirtyNumberStringKeepsOtherFields) {
    UpstreamMessageMeta meta;
    EXPECT_TRUE(ParseUpstreamMessage(
        R"({"type":"single_chat","to_user_id":"123abc"})", &meta));
    EXPECT_EQ(meta.type, "single_chat");
    EXPECT_EQ(meta.to_user_id, 0);
}

TEST(Websocket, UnsignedOverflowRejected) {
    UpstreamMessageMeta meta;
    const std::string json =
        R"({"type":"single_chat","to_user_id":18446744073709551615})";
    EXPECT_TRUE(ParseUpstreamMessage(json, &meta));
    EXPECT_EQ(meta.type, "single_chat");
    EXPECT_EQ(meta.to_user_id, 0);
}

TEST(Websocket, NestedFieldsSkipped) {
    UpstreamMessageMeta meta;
    EXPECT_TRUE(ParseUpstreamMessage(
        R"({"type":"single_chat","to_user_id":7,"extra":{"x":1},"arr":[9]})",
        &meta));
    EXPECT_EQ(meta.type, "single_chat");
    EXPECT_EQ(meta.to_user_id, 7);
}
