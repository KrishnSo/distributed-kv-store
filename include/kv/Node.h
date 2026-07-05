#pragma once

#include <string>
#include <tuple>

namespace kv {

struct NodeInfo {
    std::string id;
    std::string host;
    int port = 0;
};

inline bool operator==(const NodeInfo& lhs, const NodeInfo& rhs) {
    return std::tie(lhs.id, lhs.host, lhs.port) == std::tie(rhs.id, rhs.host, rhs.port);
}

inline bool operator!=(const NodeInfo& lhs, const NodeInfo& rhs) {
    return !(lhs == rhs);
}

}  // namespace kv
