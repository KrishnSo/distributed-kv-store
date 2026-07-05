#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <utility>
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

    struct FanoutStats {
        std::size_t attempts = 0;
        std::size_t successes = 0;
    };

    struct Metrics {
        std::atomic<uint64_t> clientGets{0};
        std::atomic<uint64_t> clientPuts{0};
        std::atomic<uint64_t> clientDeletes{0};
        std::atomic<uint64_t> getReadAttempts{0};
        std::atomic<uint64_t> getReadSuccesses{0};
        std::atomic<uint64_t> getRepairAttempts{0};
        std::atomic<uint64_t> getRepairSuccesses{0};
        std::atomic<uint64_t> putWriteAttempts{0};
        std::atomic<uint64_t> putWriteSuccesses{0};
        std::atomic<uint64_t> deleteWriteAttempts{0};
        std::atomic<uint64_t> deleteWriteSuccesses{0};
        std::atomic<uint64_t> getCoordinationMicros{0};
        std::atomic<uint64_t> putCoordinationMicros{0};
        std::atomic<uint64_t> deleteCoordinationMicros{0};
    };

    std::string handlePut(const std::string& key, const std::string& value);
    std::string handleGet(const std::string& key);
    std::string handleDelete(const std::string& key);
    std::string handleLocalPut(const std::string& key, uint64_t version, const std::string& value);
    std::string handleLocalGet(const std::string& key);
    std::string handleLocalDelete(const std::string& key, uint64_t version);

    bool applyToNode(const NodeInfo& node, const std::string& command);
    ReadResult readFromNode(const NodeInfo& node, const std::string& key);
    FanoutStats repairReplicas(const std::string& key, const StoredValue& value);
    bool shouldTryNode(const NodeInfo& node) const;
    std::size_t desiredReplicaCopies() const;
    uint64_t nextVersion();
    std::string metricsSummary() const;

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
    Metrics metrics_;
};

}  // namespace kv
