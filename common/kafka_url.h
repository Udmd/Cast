#pragma once

#include "fmt.h"

#include <cctype>
#include <string>
#include <vector>

namespace zvcast {

// workflow-kafka 的 URL 形如 kafka://host:port[,kafka://host2:port]。
// 配置里常写 127.0.0.1:9092,10.0.0.2:9092，这里补 scheme；已带 :// 的原样保留。
inline std::string BrokersToKafkaUrl(const std::string& brokers) {
    auto trim = [](std::string s) {
        const auto start = s.find_first_not_of(" \t\r\n");
        const auto end = s.find_last_not_of(" \t\r\n");
        if (start == std::string::npos || end == std::string::npos) return std::string();
        return s.substr(start, end - start + 1);
    };

    std::vector<std::string> parts;
    size_t start = 0;
    while (start <= brokers.size()) {
        size_t comma = brokers.find(',', start);
        if (comma == std::string::npos) comma = brokers.size();
        std::string item = trim(brokers.substr(start, comma - start));
        if (!item.empty()) {
            if (item.find("://") == std::string::npos) {
                parts.push_back(fmt::format("kafka://{}", item));
            } else {
                parts.push_back(std::move(item));
            }
        }
        if (comma == brokers.size()) break;
        start = comma + 1;
    }
    return fmt::format("{}", fmt::join(parts, ","));
}

}  // namespace zvcast
