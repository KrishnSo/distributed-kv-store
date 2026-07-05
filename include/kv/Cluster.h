#pragma once

#include <cstddef>
#include <shared_mutex>
#include <string>
#include <unordered_map>
#include <vector>

#include "kv/ConsistentHash.h"
#include "kv/Node.h"

namespace kv {

std::vector<NodeInfo> parseClusterSpec(const std::string& spec);
std::string formatClusterSpec(const std::vector<NodeInfo>& nodes);

class ClusterState {
public:
    ClusterState(
        std::vector<NodeInfo> nodes,
        std::string selfId,
        std::size_t replicationFactor,
        std::size_t virtualNodes = 128);

    std::vector<NodeInfo> preferenceListForKey(
        const std::string& key,
        std::size_t maxNodes,
        bool onlyAlive) const;

    std::vector<NodeInfo> replicaTargetsForKey(const std::string& key) const;

    void markAlive(const std::string& nodeId);
    void markDead(const std::string& nodeId);
    bool isAlive(const std::string& nodeId) const;

    std::size_t aliveCount() const;
    std::size_t nodeCount() const;
    std::size_t replicationFactor() const noexcept;
    std::string selfId() const;
    std::vector<NodeInfo> nodes() const;
    std::string describeStatus() const;

private:
    std::vector<NodeInfo> nodes_;
    std::string selfId_;
    std::size_t replicationFactor_;
    ConsistentHash ring_;

    mutable std::shared_mutex mutex_;
    std::unordered_map<std::string, bool> alive_;
};

}  // namespace kv
