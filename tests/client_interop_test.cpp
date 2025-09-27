// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
// tests/client_interop_test.cpp
#include <muRPC/client.hpp>
#include <muRPC/server.hpp>
#include <thread>
#include <iostream>
#include <chrono>
#include <atomic>
#include <future>
using namespace muRPC;

bool test_passed = false;

int main() {
    const uint16_t TEST_PORT = 8099;
    Json resp;

    // === Сервер ===
    muRPC::Json server_config = muRPC::Json::object();
    server_config.set("port", static_cast<int>(TEST_PORT));
    server_config.set("host", "127.0.0.1");
    // Add worker threads configuration for the new multi-threaded cepoll implementation
    server_config.set("thread_count", 4);  // Use 4 worker threads as commonly used in the tests
    Server server(server_config);
    
    std::cout << "[TEST] Server started" << std::endl;

    // === Клиент A: регистрирует метод echo и запускает фон ===
    muRPC::Json client_a_config = muRPC::Json::object();
    client_a_config.set("host", "127.0.0.1");                  // строка, по умолчанию "127.0.0.1"
    client_a_config.set("port", static_cast<int>(TEST_PORT));  // число, по умолчанию 8080
    //client_a_config.set("client_id", "client_a");              // строка, опционально — для регистрации на шине
    client_a_config.set("call_timeout_ms", 30000);             // число, мс, по умолчанию 30000 (30 сек)
    client_a_config.set("keepalive_interval_ms", 2000);        // число, мс, по умолчанию 2000 (2 сек); 0 — отключить
    // Enable logging for client A
    client_a_config.set("logging", muRPC::Json::object());
    client_a_config["logging"].set("enabled", true);
    client_a_config["logging"].set("level", "DEBUG");

    Client client_a(client_a_config);

    resp = client_a.register_client("client_a");
    if (!resp.contains("result")) {
        std::cout << "[TEST] FAILED at " <<__LINE__<< ": Failed to register client: " << serialize_json(resp["error"]) << std::endl;
        return 1;
    }

    resp = client_a.register_method("echo", [](const Json& params) {
        std::cout << "[CLIENT A] echo called with: " << serialize_json(params) << std::endl;
        return params;
    });
    if (!resp.contains("result")) {
        std::cout << "[TEST] FAILED at " <<__LINE__<< ": Failed to register method: " << serialize_json(resp["error"]) << std::endl;
        return 1;
    }

    // === Клиент B: вызывает echo асинхронно ===
    muRPC::Json client_b_config = muRPC::Json::object();
    client_b_config.set("host", "127.0.0.1");
    client_b_config.set("port", static_cast<int>(TEST_PORT));
    //client_b_config.set("client_id", "client_b");
    // Enable logging for client B
    client_b_config.set("logging", muRPC::Json::object());
    client_b_config["logging"].set("enabled", true);
    client_b_config["logging"].set("level", "DEBUG");
    Client client_b(client_b_config);

    resp = client_b.register_client("client_b");
    if (!resp.contains("result")) {
        std::cout << "[TEST] FAILED at " <<__LINE__<< ": Failed to register client: " << serialize_json(resp["error"]) << std::endl;
        return 1;
    }

    // Test for double registration
    resp = client_b.register_client("client_a");
    if (resp.contains("result")) {
        std::cout << "[TEST] FAILED at " <<__LINE__<< ": Register client twice not failed, should fail" << std::endl;
        return 1;
    }
    resp = client_b.register_method("echo", {});
    if (resp.contains("result")) {
        std::cout << "[TEST] FAILED at " <<__LINE__<< ": Register method twice not failed, should fail" << std::endl;
        return 1;
    }
    if (serialize_json(resp["error"]) != R"({"code":-32602,"message":"Method already registered"})") {
        std::cout << "[TEST] FAILED at " <<__LINE__<< ": Wrong error: "<<serialize_json(resp["error"])<< std::endl;
        return 1;
    }

    Json params = Json::array();
    params.set(0, "Hello from B!");
    params.set(1, 42);

    std::promise<Json> result_promise;
    auto result_future = result_promise.get_future();

    client_b.call("echo", params, [&result_promise](Json response) {
        result_promise.set_value(std::move(response));
    });

    // Ждём ответа
    if (result_future.wait_for(std::chrono::seconds(5)) != std::future_status::ready) {
        std::cout << "[TEST] FAILED at " <<__LINE__<< ": Call timeout" << std::endl;
        test_passed = false;
    } else {
        Json result = result_future.get();
        if (result.contains("error")) {
            std::cout << "[TEST] FAILED at " <<__LINE__<< ": Got error: " << serialize_json(result["error"]) << std::endl;
            test_passed = false;
        } else if (result.contains("result") && result["result"].is_array()) {
            auto r = result["result"];
            if (r.array_size() >= 2 &&
                r[0].get_string() == "Hello from B!" &&
                static_cast<int32_t>(r[1].get_number()) == 42) {
                test_passed = true;
                std::cout << "[TEST] PASSED: Inter-client RPC works!" << std::endl;
            } else {
                std::cout << "[TEST] FAILED at " <<__LINE__<< ": Unexpected result format" << std::endl;
                test_passed = false;
            }
        } else {
            std::cout << "[TEST] FAILED at " <<__LINE__<< ": Missing result or invalid type" << std::endl;
            test_passed = false;
        }
    }

    // Explicitly destroy clients to ensure all resources are properly cleaned up
    client_a.destroy();
    client_b.destroy();

    //server.stop(); // Not necessary

    return test_passed ? 0 : 1;
}
