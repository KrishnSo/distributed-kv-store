#include "kv/TcpServer.h"

#include <cerrno>
#include <cstring>
#include <iostream>
#include <utility>

#include <netdb.h>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include "kv/NetworkUtils.h"

namespace kv {

TcpServer::TcpServer(std::string host, int port, Handler handler)
    : host_(std::move(host)), requestedPort_(port), handler_(std::move(handler)) {}

TcpServer::~TcpServer() {
    stop();
}

bool TcpServer::start() {
    if (running_) {
        return true;
    }

    addrinfo hints{};
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_family = AF_UNSPEC;
    hints.ai_flags = AI_PASSIVE;

    addrinfo* addresses = nullptr;
    const std::string portText = std::to_string(requestedPort_);
    const char* host = host_.empty() ? nullptr : host_.c_str();
    const int gai = getaddrinfo(host, portText.c_str(), &hints, &addresses);
    if (gai != 0) {
        std::cerr << "getaddrinfo failed: " << gai_strerror(gai) << "\n";
        return false;
    }

    for (addrinfo* current = addresses; current != nullptr; current = current->ai_next) {
        listenFd_ = socket(current->ai_family, current->ai_socktype, current->ai_protocol);
        if (listenFd_ < 0) {
            continue;
        }

        int enabled = 1;
        setsockopt(listenFd_, SOL_SOCKET, SO_REUSEADDR, &enabled, sizeof(enabled));
#ifdef SO_NOSIGPIPE
        setsockopt(listenFd_, SOL_SOCKET, SO_NOSIGPIPE, &enabled, sizeof(enabled));
#endif

        if (bind(listenFd_, current->ai_addr, current->ai_addrlen) == 0 &&
            listen(listenFd_, SOMAXCONN) == 0) {
            sockaddr_storage boundAddress{};
            socklen_t boundAddressSize = sizeof(boundAddress);
            if (getsockname(listenFd_, reinterpret_cast<sockaddr*>(&boundAddress), &boundAddressSize) == 0) {
                if (boundAddress.ss_family == AF_INET) {
                    actualPort_ = ntohs(reinterpret_cast<sockaddr_in*>(&boundAddress)->sin_port);
                } else if (boundAddress.ss_family == AF_INET6) {
                    actualPort_ = ntohs(reinterpret_cast<sockaddr_in6*>(&boundAddress)->sin6_port);
                } else {
                    actualPort_ = requestedPort_;
                }
            } else {
                actualPort_ = requestedPort_;
            }
            break;
        }

        closeSocketQuietly(listenFd_);
        listenFd_ = -1;
    }

    freeaddrinfo(addresses);

    if (listenFd_ < 0) {
        std::cerr << "failed to bind " << host_ << ":" << requestedPort_ << ": " << std::strerror(errno)
                  << "\n";
        return false;
    }

    running_ = true;
    acceptThread_ = std::thread(&TcpServer::acceptLoop, this);
    return true;
}

void TcpServer::stop() {
    if (!running_.exchange(false)) {
        return;
    }

    if (listenFd_ >= 0) {
        shutdown(listenFd_, SHUT_RDWR);
        closeSocketQuietly(listenFd_);
        listenFd_ = -1;
    }

    {
        std::lock_guard<std::mutex> lock(clientsMutex_);
        for (int clientFd : clients_) {
            shutdown(clientFd, SHUT_RDWR);
        }
    }

    if (acceptThread_.joinable()) {
        acceptThread_.join();
    }

    std::lock_guard<std::mutex> lock(workersMutex_);
    for (std::thread& worker : workers_) {
        if (worker.joinable()) {
            worker.join();
        }
    }
    workers_.clear();
}

int TcpServer::port() const noexcept {
    return actualPort_;
}

bool TcpServer::running() const noexcept {
    return running_;
}

void TcpServer::acceptLoop() {
    while (running_) {
        sockaddr_storage clientAddress{};
        socklen_t clientAddressSize = sizeof(clientAddress);
        const int clientFd = accept(listenFd_, reinterpret_cast<sockaddr*>(&clientAddress), &clientAddressSize);
        if (clientFd < 0) {
            if (running_ && errno != EINTR) {
                std::cerr << "accept failed: " << std::strerror(errno) << "\n";
            }
            continue;
        }

        setSocketTimeouts(clientFd, 10000);

        std::lock_guard<std::mutex> lock(workersMutex_);
        workers_.emplace_back(&TcpServer::handleConnection, this, clientFd);
    }
}

void TcpServer::handleConnection(int clientFd) {
    trackClient(clientFd);
    while (running_) {
        std::optional<std::string> line = readLineFromSocket(clientFd);
        if (!line.has_value()) {
            break;
        }

        std::string response;
        try {
            response = handler_(*line);
        } catch (const std::exception& ex) {
            response = std::string("ERROR ") + ex.what();
        } catch (...) {
            response = "ERROR internal server error";
        }

        if (!writeAllToSocket(clientFd, response + "\n")) {
            break;
        }
    }
    untrackClient(clientFd);
    closeSocketQuietly(clientFd);
}

void TcpServer::trackClient(int clientFd) {
    std::lock_guard<std::mutex> lock(clientsMutex_);
    clients_.insert(clientFd);
}

void TcpServer::untrackClient(int clientFd) {
    std::lock_guard<std::mutex> lock(clientsMutex_);
    clients_.erase(clientFd);
}

}  // namespace kv
