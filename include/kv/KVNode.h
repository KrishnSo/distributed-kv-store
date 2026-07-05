#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "kv/Cluster.h"
#include "kv/KVStore.h"
#include "kv/Node.h"

namespace kv {

class KVNode {
public:
    KVNode(
        NodeInfo self,
        std::vector<NodeInfo> clusterNodes,
        std::size_t replicationFactor,
        std::size_t virtualNodes = 128,
        int heartbeatIntervalMs = 500,
        int peerTimeoutMs = 250);

    ~KVNode();

    KVNode(const KVNode&) = delete;
    KVNode& operator=(const KVNode&) = delete;

    std::string handleCommand(const std::string& line);

    void startHeartbeat();
    void stopHeartbeat();

    ClusterState& clusterState();
    const ClusterState& clusterState() const;
    ShardedKVStore& store();
    const NodeInfo& self() const noexcept;

private:
    struct TokenizedCommand {
        std::string op;
        std::string key;
        std::string value;
        uint64_t version = 0;
        bool valid = false;
    };

    struct ReadResult {
        bool reached = false;
        bool hasEntry = false;
        StoredValue entry;
    };

    std::string handlePut(const std::string& key, const std::string& value);
    std::string handleGet(const std::string& key);
    std::string handleDelete(const std::string& key);
    std::string handleLocalPut(const std::string& key, uint64_t version, const std::string& value);
    std::string handleLocalGet(const std::string& key);
    std::string handleLocalDelete(const std::string& key, uint64_t version);

    bool applyToNode(const NodeInfo& node, const std::string& command);
    ReadResult readFromNode(const NodeInfo& node, const std::string& key);
    void repairReplicas(const std::string& key, const StoredValue& value);
    bool shouldTryNode(const NodeInfo& node) const;
    std::size_t desiredReplicaCopies() const;
    uint64_t nextVersion();

    void heartbeatLoop();

    NodeInfo self_;
    ClusterState cluster_;
    ShardedKVStore store_;
    std::size_t replicationFactor_;
    int heartbeatIntervalMs_;
    int peerTimeoutMs_;

    std::atomic<bool> heartbeatRunning_{false};
    std::thread heartbeatThread_;
    std::atomic<uint64_t> versionCounter_{0};
};

}  // namespace kv
