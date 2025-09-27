// include/muRPC/server.hpp
// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
#pragma once
#include <string>
#include <functional>
#include <memory>
#include <muRPC/json.hpp>

namespace muRPC {
using MethodHandler = std::function<Json(const Json& request)>;

class Server {
public:
    explicit Server(const std::string& config_json);
    explicit Server(const muRPC::Json& config);
    ~Server();
    void register_method(const std::string& name, MethodHandler handler);
    void stop();
    struct Stats {
        size_t current_connections = 0;
        size_t total_connected = 0;
        size_t total_disconnected = 0;
    };
    Stats get_stats() const;
private:
    struct Impl;
    std::unique_ptr<Impl> pimpl_;
};
} // namespace muRPC
