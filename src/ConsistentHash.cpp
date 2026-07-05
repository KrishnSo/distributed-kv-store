#include "kv/ConsistentHash.h"

#include <algorithm>
#include <string>
#include <unordered_set>

#include "kv/Hash.h"

namespace kv {

ConsistentHash::ConsistentHash(std::vector<NodeInfo> nodes, std::size_t virtualNodes)
    : nodes_(std::move(nodes)), virtualNodes_(virtualNodes == 0 ? 1 : virtualNodes) {
    rebuild();
}

std::vector<NodeInfo> ConsistentHash::getPreferenceList(
    const std::string& key,
    std::size_t maxNodes,
    const std::unordered_set<std::string>& excludedNodeIds) const {
    std::vector<NodeInfo> result;
    if (ring_.empty() || maxNodes == 0) {
        return result;
    }

    const uint64_t keyHash = fnv1a64(key);
    auto it = std::lower_bound(
        ring_.begin(),
        ring_.end(),
        keyHash,
        [](const RingEntry& entry, uint64_t hash) { return entry.hash < hash; });

    std::unordered_set<std::string> seen;
    std::size_t index = static_cast<std::size_t>(std::distance(ring_.begin(), it));
    for (std::size_t visited = 0; visited < ring_.size() && result.size() < maxNodes; ++visited) {
        const RingEntry& entry = ring_[(index + visited) % ring_.size()];
        const NodeInfo& node = nodes_[entry.nodeIndex];
        if (seen.count(node.id) != 0 || excludedNodeIds.count(node.id) != 0) {
            continue;
        }
        seen.insert(node.id);
        result.push_back(node);
    }

    return result;
}

const std::vector<NodeInfo>& ConsistentHash::nodes() const noexcept {
    return nodes_;
}

std::size_t ConsistentHash::virtualNodeCount() const noexcept {
    return virtualNodes_;
}

void ConsistentHash::rebuild() {
    ring_.clear();
    ring_.reserve(nodes_.size() * virtualNodes_);

    for (std::size_t nodeIndex = 0; nodeIndex < nodes_.size(); ++nodeIndex) {
        const NodeInfo& node = nodes_[nodeIndex];
        for (std::size_t replica = 0; replica < virtualNodes_; ++replica) {
            const std::string token = node.id + "#" + std::to_string(replica);
            ring_.push_back({fnv1a64(token), nodeIndex});
        }
    }

    std::sort(ring_.begin(), ring_.end(), [](const RingEntry& lhs, const RingEntry& rhs) {
        if (lhs.hash == rhs.hash) {
            return lhs.nodeIndex < rhs.nodeIndex;
        }
        return lhs.hash < rhs.hash;
    });
}

}  // namespace kv
