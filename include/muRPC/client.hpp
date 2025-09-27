// include/muRPC/client.hpp
// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
#pragma once
#include <string>
#include <functional>
#include <memory>
#include <muRPC/json.hpp>
#include <muRPC/constants.hpp>
#include <future>

namespace muRPC {
using MethodHandler = std::function<Json(const Json& params)>;

class Client {
public:
    explicit Client(const std::string& config_json,
                    std::function<void()> connection_lost_handler = {});
    explicit Client(const muRPC::Json& config,
                    std::function<void()> connection_lost_handler = {});
    ~Client();

    // Асинхронный вызов — основной API
    void call(const std::string& method, const Json& params, std::function<void(Json)> callback);

    // Синхронные версии
    Json call_sync(const std::string& method, const Json& params = Json::array());

    Json register_client(const std::string& client_id);
    Json register_method(const std::string& method, MethodHandler handler);
    void notify(const std::string& method, const Json& params = Json::array());

    // Уведомления: подписка и отписка
    Json subscribe_notification(const std::string& event, std::function<void(const Json& params)> callback);
    Json unsubscribe_notification(const std::string& event);

    // Explicit cleanup method to ensure all resources are properly released
    void destroy();
private:
    struct Impl;
    std::function<void()> connection_lost_handler_;
    std::unique_ptr<Impl> pimpl_;
};
} // namespace muRPC
