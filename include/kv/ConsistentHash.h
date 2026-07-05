#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <unordered_set>
#include <vector>

#include "kv/Node.h"

namespace kv {

class ConsistentHash {
public:
    explicit ConsistentHash(std::vector<NodeInfo> nodes = {}, std::size_t virtualNodes = 128);

    std::vector<NodeInfo> getPreferenceList(
        const std::string& key,
        std::size_t maxNodes,
        const std::unordered_set<std::string>& excludedNodeIds = {}) const;

    const std::vector<NodeInfo>& nodes() const noexcept;
    std::size_t virtualNodeCount() const noexcept;

private:
    struct RingEntry {
        uint64_t hash;
        std::size_t nodeIndex;
    };

    void rebuild();

    std::vector<NodeInfo> nodes_;
    std::size_t virtualNodes_;
    std::vector<RingEntry> ring_;
};

}  // namespace kv
