#pragma once

// 客户端 IP 解析：只有直接 peer 命中 trusted_proxies 时才解析 X-Forwarded-For，
// 并从右向左取第一个“非可信代理”的地址，防止客户端伪造 XFF 绕过限流。

#include <string>
#include <string_view>

namespace zvcast {

/** 判断 ip 是否在逗号分隔的 trusted_proxies（支持单 IP 与 CIDR）中。 */
bool IsTrustedProxy(std::string_view ip, std::string_view trusted_proxies);

/**
 * 解析真实客户端 IP：
 * - 直接 peer 不可信时忽略 X-Forwarded-For，返回 peer_ip；
 * - peer 可信时解析 XFF，从右向左跳过可信代理，取第一个非可信地址；
 * - XFF 缺失/全部可信时回退为 peer_ip。
 */
std::string ResolveClientIp(std::string_view peer_ip,
                            std::string_view x_forwarded_for,
                            std::string_view trusted_proxies);

}  // namespace zvcast
