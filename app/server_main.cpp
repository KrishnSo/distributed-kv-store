#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdlib>
#include <iostream>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "kv/Cluster.h"
#include "kv/KVNode.h"
#include "kv/TcpServer.h"

namespace {

std::atomic<bool> stopRequested{false};

void handleSignal(int) {
    stopRequested = true;
}

void usage(const char* program) {
    std::cerr
        << "Usage: " << program
        << " --id node0 --host 127.0.0.1 --port 19000 "
           "[--cluster node0:127.0.0.1:19000,node1:127.0.0.1:19001] "
           "[--replication-factor 1] [--virtual-nodes 128] "
           "[--heartbeat-ms 500] [--timeout-ms 250]\n";
}

int parseInt(const std::unordered_map<std::string, std::string>& opts, const std::string& key, int fallback) {
    auto it = opts.find(key);
    if (it == opts.end()) {
        return fallback;
    }
    return std::stoi(it->second);
}

std::string parseString(
    const std::unordered_map<std::string, std::string>& opts,
    const std::string& key,
    const std::string& fallback) {
    auto it = opts.find(key);
    return it == opts.end() ? fallback : it->second;
}

}  // namespace

int main(int argc, char** argv) {
    std::unordered_map<std::string, std::string> opts;
    for (int i = 1; i < argc; ++i) {
        const std::string arg = argv[i];
        if (arg == "--help" || arg == "-h") {
            usage(argv[0]);
            return 0;
        }
        if (arg.rfind("--", 0) == 0 && i + 1 < argc) {
            opts[arg.substr(2)] = argv[++i];
        } else {
            usage(argv[0]);
            return 2;
        }
    }

    if (opts.count("id") == 0 || opts.count("port") == 0) {
        usage(argv[0]);
        return 2;
    }

    const std::string id = parseString(opts, "id", "");
    const std::string host = parseString(opts, "host", "127.0.0.1");
    const int port = parseInt(opts, "port", 0);
    const std::size_t replicationFactor = static_cast<std::size_t>(parseInt(opts, "replication-factor", 1));
    const std::size_t virtualNodes = static_cast<std::size_t>(parseInt(opts, "virtual-nodes", 128));
    const int heartbeatMs = parseInt(opts, "heartbeat-ms", 500);
    const int timeoutMs = parseInt(opts, "timeout-ms", 250);

    std::vector<kv::NodeInfo> clusterNodes;
    try {
        if (opts.count("cluster") != 0) {
            clusterNodes = kv::parseClusterSpec(opts["cluster"]);
        } else {
            clusterNodes = {{id, host, port}};
        }
    } catch (const std::exception& ex) {
        std::cerr << "invalid cluster: " << ex.what() << "\n";
        return 2;
    }

    kv::NodeInfo self{id, host, port};
    bool foundSelf = false;
    for (const kv::NodeInfo& node : clusterNodes) {
        if (node.id == id) {
            self = node;
            foundSelf = true;
            break;
        }
    }

    if (!foundSelf) {
        std::cerr << "node id " << id << " is not present in cluster\n";
        return 2;
    }

    std::signal(SIGINT, handleSignal);
    std::signal(SIGTERM, handleSignal);
#ifdef SIGPIPE
    std::signal(SIGPIPE, SIG_IGN);
#endif

    try {
        kv::KVNode node(self, clusterNodes, replicationFactor, virtualNodes, heartbeatMs, timeoutMs);
        kv::TcpServer server(self.host, self.port, [&](const std::string& line) { return node.handleCommand(line); });

        if (!server.start()) {
            return 1;
        }
        node.startHeartbeat();

        std::cerr << "kv-server " << self.id << " listening on " << self.host << ":" << server.port()
                  << " cluster=" << kv::formatClusterSpec(clusterNodes)
                  << " replication_factor=" << replicationFactor << "\n";

        while (!stopRequested) {
            std::this_thread::sleep_for(std::chrono::milliseconds(200));
        }

        node.stopHeartbeat();
        server.stop();
    } catch (const std::exception& ex) {
        std::cerr << "server failed: " << ex.what() << "\n";
        return 1;
    }

    return 0;
}
