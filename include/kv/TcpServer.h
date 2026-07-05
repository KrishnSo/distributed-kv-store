#pragma once

#include <atomic>
#include <functional>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_set>
#include <vector>

namespace kv {

class TcpServer {
public:
    using Handler = std::function<std::string(const std::string&)>;

    TcpServer(std::string host, int port, Handler handler);
    ~TcpServer();

    TcpServer(const TcpServer&) = delete;
    TcpServer& operator=(const TcpServer&) = delete;

    bool start();
    void stop();

    int port() const noexcept;
    bool running() const noexcept;

private:
    void acceptLoop();
    void handleConnection(int clientFd);
    void trackClient(int clientFd);
    void untrackClient(int clientFd);

    std::string host_;
    int requestedPort_;
    int actualPort_ = 0;
    Handler handler_;

    std::atomic<bool> running_{false};
    int listenFd_ = -1;
    std::thread acceptThread_;

    std::mutex workersMutex_;
    std::vector<std::thread> workers_;

    std::mutex clientsMutex_;
    std::unordered_set<int> clients_;
};

}  // namespace kv
