#pragma once

// 服务端口令慢哈希：PBKDF2-HMAC-SHA256 + 16 字节随机盐。
// 存储格式：pbkdf2_sha256$<iterations>$<salt_hex>$<hash_hex>
//
// 客户端仍提交 MD5 后的口令字符串；服务端把它当作 PBKDF2 的输入口令，
// 所以旧库里的 32 位 hex 可以在登录成功时就地升级为新格式。

#include <string>

namespace zvcast {

inline constexpr int kDefaultPbkdf2Iterations = 100000;
inline constexpr int kPbkdf2SaltBytes = 16;
inline constexpr int kPbkdf2HashBytes = 32;

/** 生成 `pbkdf2_sha256$iter$salt$hash`；失败返回空串并写 error。 */
std::string HashPassword(const std::string& password, int iterations,
                         std::string* error = nullptr);

struct PasswordVerification {
    bool valid{false};
    /** 校验通过但需要升级（旧 32 位 hex 或迭代次数低于当前配置）。 */
    bool needs_upgrade{false};
    /** 需要升级时，同一次计算队列任务里生成的新哈希。 */
    std::string upgraded_hash;
    /** 加解密库错误（不影响旧格式校验时可能为空）。 */
    std::string error;
};

/**
 * 校验口令：
 * - 新格式：常量时间比较 PBKDF2 结果；当前迭代次数高于存储值时返回升级后的哈希；
 * - 旧格式（32 位 hex）：常量时间比较，成功后返回按当前迭代次数生成的新哈希；
 * - 非法格式或旧格式不匹配：也执行一次当前迭代次数的 PBKDF2 占位计算，
 *   使“账号不存在/错误密码/旧格式不匹配”的耗时分布一致。
 */
PasswordVerification VerifyPassword(const std::string& password,
                                    const std::string& stored,
                                    int current_iterations);

/** 是否为旧版 32 位十六进制 MD5 口令。 */
bool IsLegacyPasswordHash(const std::string& stored);

/** 是否为可解析的 `pbkdf2_sha256$...` 存储格式。 */
bool IsPbkdf2PasswordHash(const std::string& stored);

}  // namespace zvcast
