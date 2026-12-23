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

constexpr const char* kAlgorithm = "pbkdf2_sha256";
constexpr int kMaxPbkdf2Iterations = 100000000;

int NormalizeIterations(int iterations) {
    if (iterations <= 0) return kDefaultPbkdf2Iterations;
    if (iterations > kMaxPbkdf2Iterations) return kMaxPbkdf2Iterations;
    return iterations;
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
                  std::vector<unsigned char>* out) {
    if (!out) return false;
    out->assign(kPbkdf2HashBytes, 0);
    const int rc = PKCS5_PBKDF2_HMAC(
        password.data(), static_cast<int>(password.size()), salt.data(),
        static_cast<int>(salt.size()), iterations, EVP_sha256(),
        kPbkdf2HashBytes, out->data());
    return rc == 1;
}

// 占位计算：结果丢弃，只为让失败路径与正常校验耗时接近。
void BurnEquivalentWork(std::string_view password, int iterations) {
    std::vector<unsigned char> salt(kPbkdf2SaltBytes, 0);
    std::vector<unsigned char> out;
    (void)DerivePbkdf2(password, salt, NormalizeIterations(iterations), &out);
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

std::string LowerAscii(std::string s) {
    std::transform(s.begin(), s.end(), s.begin(), [](unsigned char c) {
        return static_cast<char>(std::tolower(c));
    });
    return s;
}

struct ParsedHash {
    int iterations{0};
    std::vector<unsigned char> salt;
    std::vector<unsigned char> hash;
};

bool ParsePbkdf2Hash(const std::string& stored, ParsedHash* parsed) {
    if (!parsed) return false;
    const size_t p1 = stored.find('$');
    if (p1 == std::string::npos) return false;
    const size_t p2 = stored.find('$', p1 + 1);
    if (p2 == std::string::npos) return false;
    const size_t p3 = stored.find('$', p2 + 1);
    if (p3 == std::string::npos) return false;
    if (stored.find('$', p3 + 1) != std::string::npos) return false;
    if (stored.compare(0, p1, kAlgorithm) != 0) return false;

    const std::string_view iter_text(stored.data() + p1 + 1, p2 - p1 - 1);
    int iterations = 0;
    if (iter_text.empty()) return false;
    const auto [ptr, ec] = std::from_chars(
        iter_text.data(), iter_text.data() + iter_text.size(), iterations);
    if (ec != std::errc() || ptr != iter_text.data() + iter_text.size() ||
        iterations <= 0 || iterations > kMaxPbkdf2Iterations) {
        return false;
    }

    const std::string_view salt_hex(stored.data() + p2 + 1, p3 - p2 - 1);
    const std::string_view hash_hex(stored.data() + p3 + 1,
                                    stored.size() - p3 - 1);
    std::vector<unsigned char> salt;
    std::vector<unsigned char> hash;
    if (!HexDecode(salt_hex, &salt) ||
        static_cast<int>(salt.size()) != kPbkdf2SaltBytes) {
        return false;
    }
    if (!HexDecode(hash_hex, &hash) ||
        static_cast<int>(hash.size()) != kPbkdf2HashBytes) {
        return false;
    }
    parsed->iterations = iterations;
    parsed->salt = std::move(salt);
    parsed->hash = std::move(hash);
    return true;
}

}  // namespace

std::string HashPassword(const std::string& password, int iterations,
                         std::string* error) {
    const int iter = NormalizeIterations(iterations);
    std::vector<unsigned char> salt(kPbkdf2SaltBytes, 0);
    if (RAND_bytes(salt.data(), static_cast<int>(salt.size())) != 1) {
        if (error) *error = "generate random salt failed";
        return {};
    }
    std::vector<unsigned char> hash;
    if (!DerivePbkdf2(password, salt, iter, &hash)) {
        if (error) *error = "pbkdf2 derive failed";
        return {};
    }
    return std::string(kAlgorithm) + "$" + std::to_string(iter) + "$" +
           HexEncode(salt.data(), salt.size()) + "$" +
           HexEncode(hash.data(), hash.size());
}

bool IsLegacyPasswordHash(const std::string& stored) {
    if (stored.size() != 32) return false;
    for (unsigned char c : stored) {
        if (!std::isxdigit(c)) return false;
    }
    return true;
}

bool IsPbkdf2PasswordHash(const std::string& stored) {
    ParsedHash parsed;
    return ParsePbkdf2Hash(stored, &parsed);
}

PasswordVerification VerifyPassword(const std::string& password,
                                    const std::string& stored,
                                    int current_iterations) {
    const int current_iter = NormalizeIterations(current_iterations);
    PasswordVerification result;

    if (IsLegacyPasswordHash(stored)) {
        const std::string expected = LowerAscii(stored);
        const std::string provided = LowerAscii(password);
        if (ConstantTimeEqualString(expected, provided)) {
            result.valid = true;
            std::string hash_error;
            result.upgraded_hash = HashPassword(password, current_iter, &hash_error);
            if (!result.upgraded_hash.empty()) {
                result.needs_upgrade = true;
            } else {
                result.error = hash_error.empty() ? "upgrade password hash failed"
                                                  : hash_error;
            }
            return result;
        }
        BurnEquivalentWork(password, current_iter);
        return result;
    }

    ParsedHash parsed;
    if (!ParsePbkdf2Hash(stored, &parsed)) {
        BurnEquivalentWork(password, current_iter);
        return result;
    }

    std::vector<unsigned char> derived;
    if (!DerivePbkdf2(password, parsed.salt, parsed.iterations, &derived)) {
        result.error = "pbkdf2 derive failed";
        return result;
    }
    if (!ConstantTimeEqual(derived, parsed.hash)) {
        return result;
    }

    result.valid = true;
    if (current_iter > parsed.iterations) {
        std::string hash_error;
        result.upgraded_hash = HashPassword(password, current_iter, &hash_error);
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
