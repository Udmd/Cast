#include "password_hash.h"

#include <openssl/crypto.h>
#include <openssl/evp.h>
#include <openssl/rand.h>

#include <algorithm>
#include <cctype>
#include <charconv>
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace zvcast {
namespace {

constexpr int kMaxPbkdf2Iterations = 100000000;

std::string_view TrimView(std::string_view s) {
    size_t b = 0;
    while (b < s.size() &&
           (s[b] == ' ' || s[b] == '\t' || s[b] == '\r' || s[b] == '\n')) {
        ++b;
    }
    size_t e = s.size();
    while (e > b &&
           (s[e - 1] == ' ' || s[e - 1] == '\t' || s[e - 1] == '\r' ||
            s[e - 1] == '\n')) {
        --e;
    }
    return s.substr(b, e - b);
}

std::string LowerAscii(std::string s) {
    std::transform(s.begin(), s.end(), s.begin(), [](unsigned char c) {
        return static_cast<char>(std::tolower(c));
    });
    return s;
}

struct AlgorithmSpec {
    const char* name;
    const EVP_MD* (*digest)();
    int hash_bytes;
};

// 用函数返回静态 spec，避免对临时对象取地址。
const AlgorithmSpec* ResolveAlgorithm(std::string_view canonical) {
    static constexpr AlgorithmSpec kSha256{"pbkdf2_sha256", &EVP_sha256, 32};
    static constexpr AlgorithmSpec kSha512{"pbkdf2_sha512", &EVP_sha512, 64};
    if (canonical == kSha256.name) return &kSha256;
    if (canonical == kSha512.name) return &kSha512;
    return nullptr;
}

int NormalizeIterations(int iterations) {
    if (iterations <= 0) return kDefaultPbkdf2Iterations;
    if (iterations > kMaxPbkdf2Iterations) return kMaxPbkdf2Iterations;
    return iterations;
}

PasswordHashPolicy NormalizePolicy(const PasswordHashPolicy& policy) {
    PasswordHashPolicy out;
    out.algorithm = NormalizePasswordAlgorithm(policy.algorithm);
    if (out.algorithm.empty()) out.algorithm = kDefaultPasswordAlgorithm;
    out.iterations = NormalizeIterations(policy.iterations);
    return out;
}

std::string HexEncode(const unsigned char* data, size_t len) {
    static constexpr char kHex[] = "0123456789abcdef";
    std::string out;
    out.reserve(len * 2);
    for (size_t i = 0; i < len; ++i) {
        out.push_back(kHex[data[i] >> 4]);
        out.push_back(kHex[data[i] & 0x0f]);
    }
    return out;
}

int HexNibble(char c) {
    if (c >= '0' && c <= '9') return c - '0';
    if (c >= 'a' && c <= 'f') return c - 'a' + 10;
    if (c >= 'A' && c <= 'F') return c - 'A' + 10;
    return -1;
}

bool HexDecode(std::string_view hex, std::vector<unsigned char>* out) {
    if (!out || (hex.size() % 2) != 0) return false;
    out->clear();
    out->reserve(hex.size() / 2);
    for (size_t i = 0; i < hex.size(); i += 2) {
        const int hi = HexNibble(hex[i]);
        const int lo = HexNibble(hex[i + 1]);
        if (hi < 0 || lo < 0) return false;
        out->push_back(static_cast<unsigned char>((hi << 4) | lo));
    }
    return true;
}

bool DerivePbkdf2(std::string_view password,
                  const std::vector<unsigned char>& salt, int iterations,
                  const AlgorithmSpec& algorithm,
                  std::vector<unsigned char>* out) {
    if (!out) return false;
    out->assign(static_cast<size_t>(algorithm.hash_bytes), 0);
    const int rc = PKCS5_PBKDF2_HMAC(
        password.data(), static_cast<int>(password.size()), salt.data(),
        static_cast<int>(salt.size()), iterations, algorithm.digest(),
        algorithm.hash_bytes, out->data());
    return rc == 1;
}

// 占位计算：按当前策略丢弃结果，只为让失败路径与正常校验耗时接近。
void BurnEquivalentWork(std::string_view password,
                        const PasswordHashPolicy& policy) {
    const AlgorithmSpec* spec = ResolveAlgorithm(policy.algorithm);
    if (!spec) spec = ResolveAlgorithm(kDefaultPasswordAlgorithm);
    std::vector<unsigned char> salt(kPbkdf2SaltBytes, 0);
    std::vector<unsigned char> out;
    (void)DerivePbkdf2(password, salt, policy.iterations, *spec, &out);
}

bool ConstantTimeEqual(const std::vector<unsigned char>& a,
                       const std::vector<unsigned char>& b) {
    if (a.size() != b.size() || a.empty()) return false;
    return CRYPTO_memcmp(a.data(), b.data(), a.size()) == 0;
}

bool ConstantTimeEqualString(const std::string& a, const std::string& b) {
    if (a.size() != b.size() || a.empty()) return false;
    return CRYPTO_memcmp(a.data(), b.data(), a.size()) == 0;
}

}  // namespace

std::string NormalizePasswordAlgorithm(std::string_view algorithm) {
    std::string s = LowerAscii(std::string(TrimView(algorithm)));
    std::replace(s.begin(), s.end(), '-', '_');
    if (s == "pbkdf2_sha256" || s == "pbkdf2_hmac_sha256" ||
        s == "pbkdf2_hmac_sha_256") {
        return "pbkdf2_sha256";
    }
    if (s == "pbkdf2_sha512" || s == "pbkdf2_hmac_sha512" ||
        s == "pbkdf2_hmac_sha_512") {
        return "pbkdf2_sha512";
    }
    return {};
}

std::string HashPassword(const std::string& password,
                         const PasswordHashPolicy& requested_policy,
                         std::string* error) {
    const PasswordHashPolicy policy = NormalizePolicy(requested_policy);
    const AlgorithmSpec* spec = ResolveAlgorithm(policy.algorithm);
    if (!spec) {
        if (error) *error = "unsupported password algorithm";
        return {};
    }
    std::vector<unsigned char> salt(kPbkdf2SaltBytes, 0);
    if (RAND_bytes(salt.data(), static_cast<int>(salt.size())) != 1) {
        if (error) *error = "generate random salt failed";
        return {};
    }
    std::vector<unsigned char> hash;
    if (!DerivePbkdf2(password, salt, policy.iterations, *spec, &hash)) {
        if (error) *error = "pbkdf2 derive failed";
        return {};
    }
    return std::string(spec->name) + "$" + std::to_string(policy.iterations) +
           "$" + HexEncode(salt.data(), salt.size()) + "$" +
           HexEncode(hash.data(), hash.size());
}

ParsedPasswordHash ParsePasswordHash(const std::string& stored) {
    ParsedPasswordHash parsed;
    const size_t p1 = stored.find('$');
    if (p1 == std::string::npos) return parsed;
    const size_t p2 = stored.find('$', p1 + 1);
    if (p2 == std::string::npos) return parsed;
    const size_t p3 = stored.find('$', p2 + 1);
    if (p3 == std::string::npos) return parsed;
    if (stored.find('$', p3 + 1) != std::string::npos) return parsed;

    const std::string algorithm =
        NormalizePasswordAlgorithm(stored.substr(0, p1));
    const AlgorithmSpec* spec = ResolveAlgorithm(algorithm);
    if (!spec) return parsed;

    const std::string_view iter_text(stored.data() + p1 + 1, p2 - p1 - 1);
    int iterations = 0;
    if (iter_text.empty()) return parsed;
    const auto [ptr, ec] = std::from_chars(
        iter_text.data(), iter_text.data() + iter_text.size(), iterations);
    if (ec != std::errc() || ptr != iter_text.data() + iter_text.size() ||
        iterations <= 0 || iterations > kMaxPbkdf2Iterations) {
        return parsed;
    }

    const std::string_view salt_hex(stored.data() + p2 + 1, p3 - p2 - 1);
    const std::string_view hash_hex(stored.data() + p3 + 1,
                                    stored.size() - p3 - 1);
    std::vector<unsigned char> salt;
    std::vector<unsigned char> hash;
    if (!HexDecode(salt_hex, &salt) ||
        static_cast<int>(salt.size()) != kPbkdf2SaltBytes) {
        return parsed;
    }
    if (!HexDecode(hash_hex, &hash) ||
        static_cast<int>(hash.size()) != spec->hash_bytes) {
        return parsed;
    }
    parsed.algorithm = spec->name;
    parsed.iterations = iterations;
    parsed.salt_hex = std::string(salt_hex);
    parsed.hash_hex = std::string(hash_hex);
    parsed.ok = true;
    return parsed;
}

bool IsLegacyPasswordHash(const std::string& stored) {
    if (stored.size() != 32) return false;
    for (unsigned char c : stored) {
        if (!std::isxdigit(c)) return false;
    }
    return true;
}

bool IsPbkdf2PasswordHash(const std::string& stored) {
    return ParsePasswordHash(stored).ok;
}

PasswordVerification VerifyPassword(const std::string& password,
                                    const std::string& stored,
                                    const PasswordHashPolicy& requested_policy) {
    const PasswordHashPolicy current = NormalizePolicy(requested_policy);
    PasswordVerification result;

    if (IsLegacyPasswordHash(stored)) {
        const std::string expected = LowerAscii(stored);
        const std::string provided = LowerAscii(password);
        if (ConstantTimeEqualString(expected, provided)) {
            result.valid = true;
            std::string hash_error;
            result.upgraded_hash = HashPassword(password, current, &hash_error);
            if (!result.upgraded_hash.empty()) {
                result.needs_upgrade = true;
            } else {
                result.error = hash_error.empty() ? "upgrade password hash failed"
                                                  : hash_error;
            }
            return result;
        }
        BurnEquivalentWork(password, current);
        return result;
    }

    const ParsedPasswordHash parsed = ParsePasswordHash(stored);
    if (!parsed.ok) {
        BurnEquivalentWork(password, current);
        return result;
    }
    const AlgorithmSpec* stored_spec = ResolveAlgorithm(parsed.algorithm);
    if (!stored_spec) {
        BurnEquivalentWork(password, current);
        return result;
    }
    std::vector<unsigned char> salt;
    std::vector<unsigned char> expected;
    if (!HexDecode(parsed.salt_hex, &salt) ||
        !HexDecode(parsed.hash_hex, &expected)) {
        BurnEquivalentWork(password, current);
        return result;
    }
    std::vector<unsigned char> derived;
    if (!DerivePbkdf2(password, salt, parsed.iterations, *stored_spec,
                      &derived)) {
        result.error = "pbkdf2 derive failed";
        return result;
    }
    if (!ConstantTimeEqual(derived, expected)) {
        return result;
    }

    result.valid = true;
    const bool algo_changed = parsed.algorithm != current.algorithm;
    const bool iter_needs_upgrade = current.iterations > parsed.iterations;
    if (algo_changed || iter_needs_upgrade) {
        std::string hash_error;
        result.upgraded_hash = HashPassword(password, current, &hash_error);
        if (!result.upgraded_hash.empty()) {
            result.needs_upgrade = true;
        } else {
            result.error = hash_error.empty() ? "upgrade password hash failed"
                                              : hash_error;
        }
    }
    return result;
}

}  // namespace zvcast
