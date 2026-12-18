#pragma once

// JSON 走 workflow/json_parser.h。对外 JsonParse / JsonGet* / JsonObj。
// 不要 RapidJSON allocator，不要 rj:: 类型别名。
// json_detail 是 C API 薄封装；业务代码请用 JsonVal / JsonObj。

#include "workflow/json_parser.h"

#include "fmt.h"

#include <cctype>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <limits>
#include <string>
#include <string_view>
#include <utility>

namespace zvcast {

namespace json_detail {

inline json_value_t* CopyRaw(const json_value_t* raw) {
    return raw ? json_value_copy(raw) : nullptr;
}

inline void AppendHex(unsigned char c, std::string* out) {
    static const char* kDigits = "0123456789abcdef";
    *out += "\\u00";
    *out += kDigits[c >> 4];
    *out += kDigits[c & 15];
}

inline void AppendEscaped(std::string_view s, std::string* out) {
    for (size_t i = 0; i < s.size(); ++i) {
        const unsigned char c = static_cast<unsigned char>(s[i]);
        switch (c) {
            case '"':
                *out += "\\\"";
                break;
            case '\\':
                *out += "\\\\";
                break;
            case '\b':
                *out += "\\b";
                break;
            case '\f':
                *out += "\\f";
                break;
            case '\n':
                *out += "\\n";
                break;
            case '\r':
                *out += "\\r";
                break;
            case '\t':
                *out += "\\t";
                break;
            default:
                if (c < 0x20) {
                    AppendHex(c, out);
                } else {
                    out->push_back(static_cast<char>(c));
                }
                break;
        }
    }
}

inline size_t EscapedSize(std::string_view s) {
    size_t n = 0;
    for (size_t i = 0; i < s.size(); ++i) {
        const unsigned char c = static_cast<unsigned char>(s[i]);
        switch (c) {
            case '"':
            case '\\':
            case '\b':
            case '\f':
            case '\n':
            case '\r':
            case '\t':
                n += 2;
                break;
            default:
                n += (c < 0x20) ? 6 : 1;
                break;
        }
    }
    return n;
}

inline void Quote(const char* s, std::string* out) {
    out->push_back('"');
    if (s) AppendEscaped(s, out);
    out->push_back('"');
}

inline size_t QuotedSize(const char* s) {
    return 2 + EscapedSize(s ? std::string_view(s) : std::string_view());
}

inline bool IsInt64Number(const json_value_t* v) {
    if (!v || json_value_type(v) != JSON_VALUE_NUMBER) return false;
    const double d = json_value_number(v);
    if (!std::isfinite(d)) return false;
    if (d > static_cast<double>(std::numeric_limits<int64_t>::max()) ||
        d < static_cast<double>(std::numeric_limits<int64_t>::min())) {
        return false;
    }
    return std::trunc(d) == d;
}

inline bool NumberAsInt64(const json_value_t* v, int64_t* out) {
    if (!out || !IsInt64Number(v)) return false;
    *out = static_cast<int64_t>(json_value_number(v));
    return true;
}

inline void Stringify(const json_value_t* v, std::string* out);
inline size_t CountStringify(const json_value_t* v);

inline void Stringify(const json_value_t* v, std::string* out) {
    if (!v) {
        *out += "null";
        return;
    }
    switch (json_value_type(v)) {
        case JSON_VALUE_NULL:
            *out += "null";
            break;
        case JSON_VALUE_TRUE:
            *out += "true";
            break;
        case JSON_VALUE_FALSE:
            *out += "false";
            break;
        case JSON_VALUE_STRING:
            Quote(json_value_string(v), out);
            break;
        case JSON_VALUE_NUMBER: {
            char buf[64];
            std::snprintf(buf, sizeof(buf), "%.17g", json_value_number(v));
            *out += buf;
            break;
        }
        case JSON_VALUE_OBJECT: {
            out->push_back('{');
            const char* name = nullptr;
            const json_value_t* member = nullptr;
            bool first = true;
            json_object_for_each(name, member, json_value_object(v)) {
                if (!first) out->push_back(',');
                first = false;
                Quote(name, out);
                out->push_back(':');
                Stringify(member, out);
            }
            out->push_back('}');
            break;
        }
        case JSON_VALUE_ARRAY: {
            out->push_back('[');
            const json_value_t* item = nullptr;
            bool first = true;
            json_array_for_each(item, json_value_array(v)) {
                if (!first) out->push_back(',');
                first = false;
                Stringify(item, out);
            }
            out->push_back(']');
            break;
        }
        default:
            *out += "null";
            break;
    }
}

inline size_t CountStringify(const json_value_t* v) {
    if (!v) return 4;
    switch (json_value_type(v)) {
        case JSON_VALUE_NULL:
            return 4;
        case JSON_VALUE_TRUE:
            return 4;
        case JSON_VALUE_FALSE:
            return 5;
        case JSON_VALUE_STRING:
            return QuotedSize(json_value_string(v));
        case JSON_VALUE_NUMBER: {
            char buf[64];
            return static_cast<size_t>(
                std::snprintf(buf, sizeof(buf), "%.17g", json_value_number(v)));
        }
        case JSON_VALUE_OBJECT: {
            size_t n = 2;
            const char* name = nullptr;
            const json_value_t* member = nullptr;
            bool first = true;
            json_object_for_each(name, member, json_value_object(v)) {
                if (!first) ++n;
                first = false;
                n += QuotedSize(name) + 1 + CountStringify(member);
            }
            return n;
        }
        case JSON_VALUE_ARRAY: {
            size_t n = 2;
            const json_value_t* item = nullptr;
            bool first = true;
            json_array_for_each(item, json_value_array(v)) {
                if (!first) ++n;
                first = false;
                n += CountStringify(item);
            }
            return n;
        }
        default:
            return 4;
    }
}

inline void ReplaceMember(json_object_t* obj, const char* key, json_value_t* nv) {
    if (!obj || !key || !nv) return;
    const json_value_t* old = json_object_find(key, obj);
    if (old) {
        json_value_t* removed = json_object_remove(old, obj);
        if (removed) json_value_destroy(removed);
    }
    if (!json_object_append(obj, key, 0, nv)) {
        json_value_destroy(nv);
    }
}

}  // namespace json_detail

class JsonArrRef;
inline bool JsonParseInt64Text(std::string_view s, int64_t* out);

// RAII 包装 json_value_t*：拷贝深拷贝，析构 json_value_destroy。
// nullptr 视为 JSON null。Put 会替换同名成员。
class JsonVal {
   public:
    JsonVal() : val_(nullptr) {}
    JsonVal(int64_t n)
        : val_(json_value_create(JSON_VALUE_NUMBER, static_cast<double>(n))) {}
    JsonVal(int n)
        : val_(json_value_create(JSON_VALUE_NUMBER, static_cast<double>(n))) {}
    JsonVal(bool b)
        : val_(json_value_create(b ? JSON_VALUE_TRUE : JSON_VALUE_FALSE)) {}
    JsonVal(const char* s)
        : val_(s ? json_value_create(JSON_VALUE_STRING, s) : nullptr) {}
    JsonVal(const std::string& s)
        : val_(json_value_create(JSON_VALUE_STRING, s.c_str())) {}
    JsonVal(std::string_view s) : JsonVal(std::string(s)) {}

    JsonVal(const JsonVal& other) : val_(json_detail::CopyRaw(other.val_)) {}
    JsonVal(JsonVal&& other) noexcept : val_(other.val_) { other.val_ = nullptr; }
    JsonVal& operator=(const JsonVal& other) {
        if (this != &other) Reset(json_detail::CopyRaw(other.val_));
        return *this;
    }
    JsonVal& operator=(JsonVal&& other) noexcept {
        if (this != &other) std::swap(val_, other.val_);
        return *this;
    }
    ~JsonVal() {
        if (val_) json_value_destroy(val_);
    }

    static JsonVal Object() { return Adopt(json_value_create(JSON_VALUE_OBJECT)); }
    static JsonVal Array() { return Adopt(json_value_create(JSON_VALUE_ARRAY)); }

    bool IsObject() const { return Type() == JSON_VALUE_OBJECT; }
    bool IsArray() const { return Type() == JSON_VALUE_ARRAY; }
    bool IsNull() const { return Type() == JSON_VALUE_NULL; }
    bool IsString() const { return Type() == JSON_VALUE_STRING; }
    bool IsBool() const {
        const int t = Type();
        return t == JSON_VALUE_TRUE || t == JSON_VALUE_FALSE;
    }
    bool IsNumber() const { return Type() == JSON_VALUE_NUMBER; }
    bool IsInt64() const { return json_detail::IsInt64Number(val_); }

    bool Has(const char* key) const { return FindRaw(key) != nullptr; }

    JsonVal Get(const char* key) const {
        const json_value_t* found = FindRaw(key);
        if (!found) return JsonVal();
        return Adopt(json_detail::CopyRaw(found));
    }

    bool GetObj(const char* key, JsonVal* out) const {
        if (!out) return false;
        const json_value_t* found = FindRaw(key);
        if (!found || json_value_type(found) != JSON_VALUE_OBJECT) return false;
        json_value_t* copied = json_detail::CopyRaw(found);
        if (!copied) return false;
        *out = Adopt(copied);
        return true;
    }

    bool GetString(const char* key, std::string* out) const {
        if (!out) return false;
        const json_value_t* found = FindRaw(key);
        if (!found || json_value_type(found) != JSON_VALUE_STRING) return false;
        const char* s = json_value_string(found);
        *out = s ? s : "";
        return true;
    }

    bool GetInt64(const char* key, int64_t* out) const {
        return json_detail::NumberAsInt64(FindRaw(key), out);
    }

    // 数字走 GetInt64；字符串再试 JsonParseInt64Text（兼容 "123"）。
    bool GetInt64Loose(const char* key, int64_t* out) const {
        if (!out) return false;
        const json_value_t* found = FindRaw(key);
        if (!found) return false;
        if (json_detail::NumberAsInt64(found, out)) return true;
        if (json_value_type(found) != JSON_VALUE_STRING) return false;
        const char* s = json_value_string(found);
        return s && JsonParseInt64Text(s, out);
    }

    bool NumberAsInt64(int64_t* out) const {
        return json_detail::NumberAsInt64(val_, out);
    }

    void Put(const char* key, JsonVal v) {
        if (!key) return;
        EnsureObject();
        json_value_t* nv = v.Release();
        if (!nv) return;
        json_detail::ReplaceMember(json_value_object(val_), key, nv);
    }

    std::string AsString() const {
        const char* s = IsString() ? json_value_string(val_) : nullptr;
        return s ? s : "";
    }
    int64_t AsInt64() const {
        return IsNumber() ? static_cast<int64_t>(json_value_number(val_)) : 0;
    }

    std::string Dump() const {
        std::string out;
        out.reserve(json_detail::CountStringify(val_));
        json_detail::Stringify(val_, &out);
        return out;
    }

    // 只读遍历用：例如 json_object_for_each 遍历未知键的映射。
    const json_value_t* RawPtr() const { return val_; }
    static JsonVal CopyOf(const json_value_t* raw) {
        return Adopt(json_detail::CopyRaw(raw));
    }

    bool AssignParsed(const std::string& s) {
        json_value_t* parsed = json_value_parse(s.c_str());
        if (!parsed) return false;
        Reset(parsed);
        return true;
    }

   private:
    friend class JsonArrRef;

    explicit JsonVal(json_value_t* raw) : val_(raw) {}

    static JsonVal Adopt(json_value_t* raw) { return JsonVal(raw); }

    int Type() const { return val_ ? json_value_type(val_) : JSON_VALUE_NULL; }

    const json_value_t* FindRaw(const char* key) const {
        if (!key || !IsObject()) return nullptr;
        return json_object_find(key, json_value_object(val_));
    }

    void Reset(json_value_t* raw) {
        if (val_) json_value_destroy(val_);
        val_ = raw;
    }

    json_value_t* Release() {
        json_value_t* p = val_;
        val_ = nullptr;
        return p;
    }

    void EnsureObject() {
        if (!IsObject()) Reset(json_value_create(JSON_VALUE_OBJECT));
    }

    json_array_t* MutableArrayField(const char* key) {
        if (!key) return nullptr;
        EnsureObject();
        json_object_t* obj = json_value_object(val_);
        const json_value_t* found = json_object_find(key, obj);
        if (!found || json_value_type(found) != JSON_VALUE_ARRAY) {
            json_detail::ReplaceMember(obj, key,
                                       json_value_create(JSON_VALUE_ARRAY));
            found = json_object_find(key, obj);
        }
        return found ? json_value_array(found) : nullptr;
    }

    json_value_t* val_;  // 拥有所有权；nullptr = JSON null
};

using JsonDoc = JsonVal;

// 手工解析十进制，拒绝溢出；不用 stoll，因为 JSON 数字可能超过 int64。
inline bool JsonParseInt64Text(std::string_view s, int64_t* out) {
    if (s.empty() || !out) return false;
    size_t i = 0;
    bool neg = false;
    if (s[0] == '-') {
        neg = true;
        ++i;
    }
    if (i >= s.size()) return false;
    uint64_t v = 0;
    for (; i < s.size(); ++i) {
        const char ch = s[i];
        if (ch < '0' || ch > '9') return false;
        const uint64_t d = static_cast<uint64_t>(ch - '0');
        if (v > (std::numeric_limits<uint64_t>::max() - d) / 10) return false;
        v = v * 10 + d;
    }
    if (neg) {
        const uint64_t min_abs =
            static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) + 1;
        if (v > min_abs) return false;
        *out = (v == min_abs) ? std::numeric_limits<int64_t>::min()
                              : -static_cast<int64_t>(v);
    } else {
        if (v > static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
            return false;
        }
        *out = static_cast<int64_t>(v);
    }
    return true;
}

inline bool JsonParse(const std::string& s, JsonDoc* out) {
    if (!out) return false;
    return out->AssignParsed(s);
}

inline std::string JsonDump(const JsonVal& v) { return v.Dump(); }

inline std::string JsonEscape(std::string_view s) {
    std::string out;
    out.reserve(json_detail::EscapedSize(s));
    json_detail::AppendEscaped(s, &out);
    return out;
}

inline bool JsonHas(const JsonVal& obj, const char* key) { return obj.Has(key); }

inline bool JsonGetObj(const JsonVal& obj, const char* key, JsonVal* out) {
    return obj.GetObj(key, out);
}

inline bool JsonGetString(const JsonVal& obj, const char* key,
                          std::string* out) {
    return obj.GetString(key, out);
}

inline bool JsonNumberAsInt64(const JsonVal& v, int64_t* out) {
    return v.NumberAsInt64(out);
}

inline bool JsonGetInt64(const JsonVal& obj, const char* key, int64_t* out) {
    return obj.GetInt64(key, out);
}

inline int64_t JsonGetInt64Or(const JsonVal& obj, const char* key, int64_t def) {
    int64_t v = def;
    JsonGetInt64(obj, key, &v);
    return v;
}

inline bool JsonGetInt64Loose(const JsonVal& obj, const char* key,
                              int64_t* out) {
    return obj.GetInt64Loose(key, out);
}

inline bool JsonGetInt(const JsonVal& obj, const char* key, int* out) {
    int64_t v = 0;
    if (!JsonGetInt64(obj, key, &v) || !out) return false;
    if (v < std::numeric_limits<int>::min() ||
        v > std::numeric_limits<int>::max()) {
        return false;
    }
    *out = static_cast<int>(v);
    return true;
}

inline void JsonPutVal(JsonVal* obj, const char* key, JsonVal v) {
    if (!obj || !key) return;
    obj->Put(key, std::move(v));
}

inline void JsonPutStr(JsonVal* obj, const char* key, std::string_view s) {
    JsonPutVal(obj, key, JsonVal(s));
}

inline void JsonPutI64(JsonVal* obj, const char* key, int64_t v) {
    JsonPutVal(obj, key, JsonVal(v));
}

inline std::string JsonTrySpliceObjectFields(const std::string& json,
                                             std::string_view extra_fields) {
    // 假定 json 是一个对象字面量。在最后一个 '}' 前插入 extra_fields。
    // 不解析 JSON；格式不对返回空串，调用方走完整 parse。
    size_t begin = 0;
    size_t end = json.size();
    while (begin < end &&
           std::isspace(static_cast<unsigned char>(json[begin]))) {
        ++begin;
    }
    while (end > begin &&
           std::isspace(static_cast<unsigned char>(json[end - 1]))) {
        --end;
    }
    if (end - begin < 2 || json[begin] != '{' || json[end - 1] != '}') {
        return {};
    }
    if (extra_fields.empty()) {
        return json.substr(begin, end - begin);
    }
    size_t inner_begin = begin + 1;
    size_t inner_end = end - 1;
    while (inner_begin < inner_end &&
           std::isspace(static_cast<unsigned char>(json[inner_begin]))) {
        ++inner_begin;
    }
    while (inner_end > inner_begin &&
           std::isspace(static_cast<unsigned char>(json[inner_end - 1]))) {
        --inner_end;
    }
    std::string out;
    out.reserve((end - begin) + extra_fields.size() + 1);
    out.push_back('{');
    if (inner_end > inner_begin) {
        out.append(json, inner_begin, inner_end - inner_begin);
        if (out.back() != ',') out.push_back(',');
    }
    out.append(extra_fields.data(), extra_fields.size());
    out.push_back('}');
    return out;
}

inline bool JsonRawHasKey(std::string_view json, std::string_view key) {
    // 在原文里找 "key"。假阳性（出现在字符串值里）会放弃拼接、改走 parse，是安全的。
    char buf[64];
    const size_t n = key.size();
    if (n + 2 <= sizeof(buf)) {
        buf[0] = '"';
        std::memcpy(buf + 1, key.data(), n);
        buf[n + 1] = '"';
        return json.find(std::string_view(buf, n + 2)) != std::string_view::npos;
    }
    std::string needle;
    needle.reserve(n + 2);
    needle.push_back('"');
    needle.append(key.data(), n);
    needle.push_back('"');
    return json.find(needle) != std::string_view::npos;
}

inline std::string EnrichPushJson(const std::string& original,
                                  const std::string& msg_id, int64_t msg_seq,
                                  int64_t now_ms, int64_t from_user,
                                  const std::string& client_msg_id) {
    // 热路径：原文没有 msg_id 等字段时，用字符串拼接插入，避免完整 parse。
    // 已有同名字段或拼接失败时走 JsonParse 覆盖。
    const bool can_splice =
        !JsonRawHasKey(original, "msg_id") &&
        !JsonRawHasKey(original, "msg_seq") &&
        !JsonRawHasKey(original, "create_time") &&
        !JsonRawHasKey(original, "from_user_id");
    if (can_splice) {
        std::string escaped_id;
        escaped_id.reserve(json_detail::EscapedSize(msg_id));
        json_detail::AppendEscaped(msg_id, &escaped_id);
        std::string extra;
        if (!client_msg_id.empty() &&
            !JsonRawHasKey(original, "client_msg_id")) {
            std::string escaped_cid;
            escaped_cid.reserve(json_detail::EscapedSize(client_msg_id));
            json_detail::AppendEscaped(client_msg_id, &escaped_cid);
            extra = fmt::format(
                "\"msg_id\":\"{}\",\"msg_seq\":{},\"create_time\":{},"
                "\"from_user_id\":{},\"client_msg_id\":\"{}\"",
                escaped_id, msg_seq, now_ms, from_user, escaped_cid);
        } else {
            extra = fmt::format(
                "\"msg_id\":\"{}\",\"msg_seq\":{},\"create_time\":{},"
                "\"from_user_id\":{}",
                escaped_id, msg_seq, now_ms, from_user);
        }
        std::string spliced = JsonTrySpliceObjectFields(original, extra);
        if (!spliced.empty()) return spliced;
    }

    JsonDoc d;
    if (!JsonParse(original, &d) || !d.IsObject()) return original;
    JsonPutStr(&d, "msg_id", msg_id);
    JsonPutI64(&d, "msg_seq", msg_seq);
    JsonPutI64(&d, "create_time", now_ms);
    JsonPutI64(&d, "from_user_id", from_user);
    if (!client_msg_id.empty() && !JsonHas(d, "client_msg_id")) {
        JsonPutStr(&d, "client_msg_id", client_msg_id);
    }
    return JsonDump(d);
}

inline void JsonPutBool(JsonVal* obj, const char* key, bool v) {
    JsonPutVal(obj, key, JsonVal(v));
}

inline void JsonPutTextObj(JsonVal* obj, std::string_view text) {
    JsonVal inner = JsonVal::Object();
    JsonPutStr(&inner, "text", text);
    JsonPutVal(obj, "content", std::move(inner));
}

class JsonArrRef {
   public:
    JsonArrRef(JsonVal* parent, const char* key)
        : arr_(parent ? parent->MutableArrayField(key) : nullptr) {}

    void PushBack(JsonVal entry) {
        if (!arr_) return;
        json_value_t* nv = entry.Release();
        if (!nv) return;
        if (!json_array_append(arr_, 0, nv)) json_value_destroy(nv);
    }

   private:
    json_array_t* arr_;  // 指向 parent 对象里的数组成员，不拥有；parent 须活得更久
};

// 流式拼 JSON 对象：o.Str("a","b").I64("n",1).Dump()
class JsonObj {
   public:
    JsonObj() : doc_(JsonVal::Object()) {}

    JsonVal& Raw() { return doc_; }
    const JsonVal& Raw() const { return doc_; }

    JsonObj& Str(const char* k, std::string_view v) {
        JsonPutStr(&doc_, k, v);
        return *this;
    }
    JsonObj& I64(const char* k, int64_t v) {
        JsonPutI64(&doc_, k, v);
        return *this;
    }
    JsonObj& Bool(const char* k, bool v) {
        JsonPutBool(&doc_, k, v);
        return *this;
    }

    JsonArrRef Arr(const char* k) { return JsonArrRef(&doc_, k); }

    std::string Dump() const { return JsonDump(doc_); }

   private:
    JsonVal doc_;  // 始终是 JSON object
};

}  // namespace zvcast
