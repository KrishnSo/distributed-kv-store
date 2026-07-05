cmake_minimum_required(VERSION 3.20)

project(distributed-kv-store VERSION 0.1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

find_package(Threads REQUIRED)

add_library(kvstore
    src/Cluster.cpp
    src/ConsistentHash.cpp
    src/Hash.cpp
    src/KVNode.cpp
    src/KVStore.cpp
    src/NetworkUtils.cpp
    src/TcpClient.cpp
    src/TcpServer.cpp
)

target_include_directories(kvstore PUBLIC include)
target_link_libraries(kvstore PUBLIC Threads::Threads)

if(CMAKE_CXX_COMPILER_ID MATCHES "Clang|GNU")
    target_compile_options(kvstore PRIVATE -Wall -Wextra -Wpedantic)
endif()

add_executable(kv-server app/server_main.cpp)
target_link_libraries(kv-server PRIVATE kvstore)

add_executable(kv-client app/client_main.cpp)
target_link_libraries(kv-client PRIVATE kvstore)

add_executable(kv-tests tests/test_main.cpp)
target_link_libraries(kv-tests PRIVATE kvstore)

enable_testing()
add_test(NAME kv-tests COMMAND kv-tests)
