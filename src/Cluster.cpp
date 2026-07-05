#include "kv/Cluster.h"

#include <algorithm>
#include <mutex>
#include <sstream>
#include <stdexcept>
#include <unordered_set>

namespace kv {

namespace {

std::vector<std::string> split(const std::string& input, char delimiter) {
    std::vector<std::string> parts;
    std::stringstream stream(input);
    std::string part;
    while (std::getline(stream, part, delimiter)) {
        if (!part.empty()) {
            parts.push_back(part);
        }
    }
    return parts;
}

}  // namespace

std::vector<NodeInfo> parseClusterSpec(const std::string& spec) {
    std::vector<NodeInfo> nodes;
    if (spec.empty()) {
        return nodes;
    }

    for (const std::string& nodeSpec : split(spec, ',')) {
        std::vector<std::string> fields = split(nodeSpec, ':');
        if (fields.size() != 3) {
            throw std::invalid_argument("cluster entries must be id:host:port");
        }

        int port = 0;
        try {
            port = std::stoi(fields[2]);
        } catch (const std::exception&) {
            throw std::invalid_argument("cluster port must be an integer");
        }

        if (fields[0].empty() || fields[1].empty() || port <= 0) {
            throw std::invalid_argument("cluster entries require non-empty id, host, and positive port");
        }

        nodes.push_back({fields[0], fields[1], port});
    }

    return nodes;
}

std::string formatClusterSpec(const std::vector<NodeInfo>& nodes) {
    std::ostringstream output;
    for (std::size_t i = 0; i < nodes.size(); ++i) {
        if (i != 0) {
            output << ',';
        }
        output << nodes[i].id << ':' << nodes[i].host << ':' << nodes[i].port;
    }
    return output.str();
}

ClusterState::ClusterState(
    std::vector<NodeInfo> nodes,
    std::string selfId,
    std::size_t replicationFactor,
    std::size_t virtualNodes)
    : nodes_(std::move(nodes)),
      selfId_(std::move(selfId)),
      replicationFactor_(replicationFactor),
      ring_(nodes_, virtualNodes) {
    if (nodes_.empty()) {
        throw std::invalid_argument("cluster must contain at least one node");
    }

    bool foundSelf = false;
    for (const NodeInfo& node : nodes_) {
        alive_[node.id] = true;
        foundSelf = foundSelf || node.id == selfId_;
    }

    if (!foundSelf) {
        throw std::invalid_argument("self id must be present in cluster");
    }
}

std::vector<NodeInfo> ClusterState::preferenceListForKey(
    const std::string& key,
    std::size_t maxNodes,
    bool onlyAlive) const {
    std::unordered_set<std::string> excluded;
    {
        std::shared_lock<std::shared_mutex> lock(mutex_);
        if (onlyAlive) {
            for (const auto& [nodeId, alive] : alive_) {
                if (!alive) {
                    excluded.insert(nodeId);
                }
            }
        }
    }

    return ring_.getPreferenceList(key, maxNodes, excluded);
}

std::vector<NodeInfo> ClusterState::replicaTargetsForKey(const std::string& key) const {
    const std::size_t desired = std::min(replicationFactor_ + 1, aliveCount());
    return preferenceListForKey(key, desired, true);
}

void ClusterState::markAlive(const std::string& nodeId) {
    std::unique_lock<std::shared_mutex> lock(mutex_);
    alive_[nodeId] = true;
}

void ClusterState::markDead(const std::string& nodeId) {
    if (nodeId == selfId_) {
        return;
    }
    std::unique_lock<std::shared_mutex> lock(mutex_);
    auto it = alive_.find(nodeId);
    if (it != alive_.end()) {
        it->second = false;
    }
}

bool ClusterState::isAlive(const std::string& nodeId) const {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    auto it = alive_.find(nodeId);
    return it != alive_.end() && it->second;
}

std::size_t ClusterState::aliveCount() const {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    return static_cast<std::size_t>(std::count_if(alive_.begin(), alive_.end(), [](const auto& entry) {
        return entry.second;
    }));
}

std::size_t ClusterState::nodeCount() const {
    return nodes_.size();
}

std::size_t ClusterState::replicationFactor() const noexcept {
    return replicationFactor_;
}

std::string ClusterState::selfId() const {
    return selfId_;
}

std::vector<NodeInfo> ClusterState::nodes() const {
    return nodes_;
}

std::string ClusterState::describeStatus() const {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    std::ostringstream output;
    for (std::size_t i = 0; i < nodes_.size(); ++i) {
        if (i != 0) {
            output << ',';
        }
        const auto it = alive_.find(nodes_[i].id);
        const bool alive = it != alive_.end() && it->second;
        output << nodes_[i].id << '=' << (alive ? "up" : "down");
    }
    return output.str();
}

}  // namespace kv
