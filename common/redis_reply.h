#pragma once

#include "workflow/RedisMessage.h"

#include <cstdint>
#include <string>
#include <vector>

namespace zvcast {

// 单条 Redis 回复的薄包装。workflow RedisValue 拷贝进本对象，回调返回后仍可用。
class RedisReply {
   public:
    RedisReply() = default;
    explicit RedisReply(protocol::RedisValue v) : value_(std::move(v)) {}

    bool is_error() const { return value_.is_error(); }
    bool is_nil() const { return value_.is_nil(); }
    bool is_string() const { return value_.is_string(); }
    bool is_integer() const { return value_.is_int(); }
    bool is_array() const { return value_.is_array(); }

    int64_t integer() const { return value_.int_value(); }
    std::string error_message() const { return value_.string_value(); }

    // 字符串体的拷贝视图。workflow 的 string_view 在任务结束后失效，所以这里拷走。
    struct Piece {
        const char* data() const { return s.data(); }
        size_t size() const { return s.size(); }
        std::string s;  // 实际缓冲
    };
    Piece data() const {
        const std::string* view = value_.string_view();
        Piece p;
        if (view) p.s = *view;
        return p;
    }

    size_t size() const { return value_.arr_size(); }
    RedisReply operator[](size_t i) const {
        if (!value_.is_array() || i >= value_.arr_size()) return RedisReply();
        return RedisReply(value_[i]);
    }

   private:
    protocol::RedisValue value_;  // pipeline 里一条命令的回复
};

}  // namespace zvcast
