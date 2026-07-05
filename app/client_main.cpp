#include <algorithm>
#include <cctype>
#include <iostream>
#include <sstream>
#include <string>
#include <vector>

#include "kv/TcpClient.h"

namespace {

void usage(const char* program) {
    std::cerr << "Usage: " << program
              << " --host 127.0.0.1 --port 19000 [--timeout-ms 500] GET key\n"
              << "       " << program << " --host 127.0.0.1 --port 19000 PUT key value\n"
              << "       " << program << " --host 127.0.0.1 --port 19000 DELETE key\n";
}

std::string joinValue(const std::vector<std::string>& parts, std::size_t start) {
    std::ostringstream out;
    for (std::size_t i = start; i < parts.size(); ++i) {
        if (i != start) {
            out << ' ';
        }
        out << parts[i];
    }
    return out.str();
}

}  // namespace

int main(int argc, char** argv) {
    std::string host = "127.0.0.1";
    int port = 19000;
    int timeoutMs = 500;
    std::vector<std::string> positional;

    for (int i = 1; i < argc; ++i) {
        const std::string arg = argv[i];
        if (arg == "--help" || arg == "-h") {
            usage(argv[0]);
            return 0;
        }
        if (arg == "--host" && i + 1 < argc) {
            host = argv[++i];
        } else if (arg == "--port" && i + 1 < argc) {
            port = std::stoi(argv[++i]);
        } else if (arg == "--timeout-ms" && i + 1 < argc) {
            timeoutMs = std::stoi(argv[++i]);
        } else {
            positional.push_back(arg);
        }
    }

    if (positional.empty()) {
        usage(argv[0]);
        return 2;
    }

    std::string op = positional[0];
    std::transform(op.begin(), op.end(), op.begin(), [](unsigned char ch) { return static_cast<char>(std::toupper(ch)); });

    std::string command;
    if (op == "GET" && positional.size() == 2) {
        command = "GET " + positional[1];
    } else if (op == "DELETE" && positional.size() == 2) {
        command = "DELETE " + positional[1];
    } else if (op == "PUT" && positional.size() >= 3) {
        command = "PUT " + positional[1] + " " + joinValue(positional, 2);
    } else {
        usage(argv[0]);
        return 2;
    }

    kv::TcpResponse response = kv::sendCommand(host, port, command, timeoutMs);
    if (!response.networkOk) {
        std::cerr << "network error: " << response.error << "\n";
        return 1;
    }

    std::cout << response.line << "\n";
    return response.line.rfind("ERROR", 0) == 0 ? 1 : 0;
}
