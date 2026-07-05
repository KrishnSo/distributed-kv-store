#include <atomic>
#include <chrono>
#include <iostream>
#include <set>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "kv/Cluster.h"
#include "kv/ConsistentHash.h"
#include "kv/KVNode.h"
#include "kv/KVStore.h"
#include "kv/TcpClient.h"
#include "kv/TcpServer.h"

namespace {

#define REQUIRE(expr)                                                                                \
    do {                                                                                             \
        if (!(expr)) {                                                                               \
            throw std::runtime_error(std::string("requirement failed: ") + #expr + " at " + __FILE__ + \
                                     ":" + std::to_string(__LINE__));                                \
        }                                                                                            \
    } while (false)

std::vector<kv::NodeInfo> makeNodes(int count) {
    std::vector<kv::NodeInfo> nodes;
    for (int i = 0; i < count; ++i) {
        nodes.push_back({"node" + std::to_string(i), "127.0.0.1", 19000 + i});
    }
    return nodes;
}

void testConsistentHashMinimalRemapping() {
    const std::vector<kv::NodeInfo> fourNodes = makeNodes(4);
    std::vector<kv::NodeInfo> fiveNodes = fourNodes;
    fiveNodes.push_back({"node4", "127.0.0.1", 19004});

    kv::ConsistentHash ringA(fourNodes, 256);
    kv::ConsistentHash ringB(fiveNodes, 256);

    int changed = 0;
    constexpr int keyCount = 5000;
    for (int i = 0; i < keyCount; ++i) {
        const std::string key = "key-" + std::to_string(i);
        const std::string before = ringA.getPreferenceList(key, 1).front().id;
        const std::string after = ringB.getPreferenceList(key, 1).front().id;
        if (before != after) {
            ++changed;
        }
    }

    const double changedFraction = static_cast<double>(changed) / keyCount;
    REQUIRE(changedFraction > 0.05);
    REQUIRE(changedFraction < 0.45);

    const std::vector<kv::NodeInfo> preference = ringB.getPreferenceList("same-key", 3);
    std::set<std::string> uniqueIds;
    for (const kv::NodeInfo& node : preference) {
        uniqueIds.insert(node.id);
    }
    REQUIRE(preference.size() == 3);
    REQUIRE(uniqueIds.size() == 3);
}

void testReplicationTargetsSkipFailedNodes() {
    kv::ClusterState cluster(makeNodes(4), "node0", 2, 128);
    const std::vector<kv::NodeInfo> before = cluster.replicaTargetsForKey("hot-key");
    REQUIRE(before.size() == 3);

    const std::string failedNode = before.front().id == "node0" ? before.at(1).id : before.front().id;
    cluster.markDead(failedNode);

    const std::vector<kv::NodeInfo> after = cluster.replicaTargetsForKey("hot-key");
    REQUIRE(after.size() == 3);
    for (const kv::NodeInfo& node : after) {
        REQUIRE(node.id != failedNode);
    }
}

void testVersionedStoreTombstones() {
    kv::ShardedKVStore store;
    REQUIRE(store.put("alpha", "v1", 10));
    REQUIRE(!store.put("alpha", "older", 9));
    REQUIRE(store.get("alpha").value() == "v1");

    REQUIRE(store.erase("alpha", 11));
    REQUIRE(!store.get("alpha").has_value());
    REQUIRE(!store.put("alpha", "stale", 10));
    REQUIRE(!store.get("alpha").has_value());
    REQUIRE(store.put("alpha", "v2", 12));
    REQUIRE(store.get("alpha").value() == "v2");
}

void testConcurrentTcpRequests() {
    kv::NodeInfo self{"node0", "127.0.0.1", 0};
    std::vector<kv::NodeInfo> nodes{self};
    kv::KVNode node(self, nodes, 0, 64, 1000, 500);
    kv::TcpServer server("127.0.0.1", 0, [&](const std::string& line) { return node.handleCommand(line); });
    REQUIRE(server.start());
    REQUIRE(server.port() > 0);

    constexpr int threadCount = 6;
    constexpr int opsPerThread = 40;
    std::atomic<int> okCount{0};
    std::vector<std::thread> threads;

    for (int t = 0; t < threadCount; ++t) {
        threads.emplace_back([&, t] {
            for (int i = 0; i < opsPerThread; ++i) {
                const std::string key = "k-" + std::to_string(t) + "-" + std::to_string(i);
                const std::string value = "value-" + std::to_string(i);
                kv::TcpResponse put = kv::sendCommand("127.0.0.1", server.port(), "PUT " + key + " " + value, 1000);
                if (put.networkOk && put.line.rfind("OK", 0) == 0) {
                    ++okCount;
                }

                kv::TcpResponse get = kv::sendCommand("127.0.0.1", server.port(), "GET " + key, 1000);
                if (get.networkOk && get.line == "OK " + value) {
                    ++okCount;
                }
            }
        });
    }

    for (std::thread& thread : threads) {
        thread.join();
    }
    server.stop();

    REQUIRE(okCount == threadCount * opsPerThread * 2);
    REQUIRE(node.store().liveSize() == threadCount * opsPerThread);
}

}  // namespace

int main() {
    struct Test {
        const char* name;
        void (*fn)();
    };

    const std::vector<Test> tests = {
        {"consistent_hash_minimal_remapping", testConsistentHashMinimalRemapping},
        {"replication_targets_skip_failed_nodes", testReplicationTargetsSkipFailedNodes},
        {"versioned_store_tombstones", testVersionedStoreTombstones},
        {"concurrent_tcp_requests", testConcurrentTcpRequests},
    };

    for (const Test& test : tests) {
        try {
            test.fn();
            std::cout << "[PASS] " << test.name << "\n";
        } catch (const std::exception& ex) {
            std::cerr << "[FAIL] " << test.name << ": " << ex.what() << "\n";
            return 1;
        }
    }

    return 0;
}
