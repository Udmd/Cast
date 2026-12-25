#pragma once

// 服务端口令慢哈希：存储格式统一为四个字段
//   algo$iter$salt$hash
//   - algo：算法标识（当前支持 pbkdf2_sha256 / pbkdf2_sha512）
//   - iter：PBKDF2 迭代次数（全库统一配置，可在升级时调整）
//   - salt：每个用户独立的 16 字节随机盐（hex）
//   - hash：派生哈希（hex，长度由算法决定）
//
// 客户端仍提交 MD5 后的口令字符串；服务端把它当作慢哈希的输入口令。
// 旧库里的 32 位 MD5 可在登录成功时就地升级为新格式；算法或迭代次数升级时
// 也在登录成功后按当前配置重新哈希并更新。

#include <string>
#include <string_view>

namespace zvcast {

inline constexpr const char* kDefaultPasswordAlgorithm = "pbkdf2_sha256";
inline constexpr int kDefaultPbkdf2Iterations = 100000;
inline constexpr int kPbkdf2SaltBytes = 16;

/** 当前统一使用的密码哈希策略（来自配置：算法 + 迭代次数）。 */
struct PasswordHashPolicy {
    std::string algorithm{kDefaultPasswordAlgorithm};
    int iterations{kDefaultPbkdf2Iterations};
};

/** 规范化算法名（大小写/连字符兼容）；不支持的算法返回空串。 */
std::string NormalizePasswordAlgorithm(std::string_view algorithm);

/** 生成 `algo$iter$salt$hash`；失败返回空串并写 error。 */
std::string HashPassword(const std::string& password,
                         const PasswordHashPolicy& policy,
                         std::string* error = nullptr);

/** 兼容旧调用：使用默认算法 pbkdf2_sha256 + 指定迭代次数。 */
inline std::string HashPassword(const std::string& password, int iterations,
                                std::string* error = nullptr) {
    return HashPassword(
        password,
        PasswordHashPolicy{std::string(kDefaultPasswordAlgorithm), iterations},
        error);
}

/** 解析后的四段存储格式。 */
struct ParsedPasswordHash {
    std::string algorithm;
    int iterations{0};
    std::string salt_hex;
    std::string hash_hex;
    bool ok{false};
};

/** 解析并校验 `algo$iter$salt$hash`（算法支持、迭代范围、盐/哈希长度）。 */
ParsedPasswordHash ParsePasswordHash(const std::string& stored);

struct PasswordVerification {
    bool valid{false};
    /** 校验通过但需要升级（旧 32 位 hex、算法变化或迭代次数低于当前配置）。 */
    bool needs_upgrade{false};
    /** 需要升级时，同一次计算队列任务里按当前策略生成的新哈希。 */
    std::string upgraded_hash;
    /** 加解密库错误（不影响旧格式校验时可能为空）。 */
    std::string error;
};

/**
 * 校验口令：
 * - 新格式：按存储中的 algo + iter 派生，常量时间比较；校验通过但 algo 与当前
 *   策略不同或 iter 低于当前迭代次数时，返回按当前策略生成的新哈希；
 * - 旧格式（32 位 hex）：常量时间比较，成功后按当前策略生成新哈希；
 * - 非法格式或旧格式不匹配：也执行一次当前策略的占位计算，使失败路径耗时接近。
 */
PasswordVerification VerifyPassword(const std::string& password,
                                    const std::string& stored,
                                    const PasswordHashPolicy& current);

/** 兼容旧调用：使用默认算法 pbkdf2_sha256 + 指定当前迭代次数。 */
inline PasswordVerification VerifyPassword(const std::string& password,
                                           const std::string& stored,
                                           int current_iterations) {
    return VerifyPassword(
        password, stored,
        PasswordHashPolicy{std::string(kDefaultPasswordAlgorithm),
                           current_iterations});
}

/** 是否为旧版 32 位十六进制 MD5 口令。 */
bool IsLegacyPasswordHash(const std::string& stored);

/** 是否为可解析的新格式 `algo$iter$salt$hash`。 */
bool IsPbkdf2PasswordHash(const std::string& stored);

}  // namespace zvcast
