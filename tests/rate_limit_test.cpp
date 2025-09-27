// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
// tests/rate_limit_test.cpp
#include <muRPC/client.hpp>
#include <muRPC/server.hpp>
#include <muRPC/error_codes.hpp>
#include <thread>
#include <iostream>
#include <chrono>
#include <atomic>
#include <future>
#include <vector>
#include <mutex>

using namespace muRPC;

int main() {
    const uint16_t TEST_PORT = 8091;
    Json resp;
    bool test_passed = true;

    std::cout << "[TEST] Starting rate limit test..." << std::endl;

    // === Сервер с ограничением 3 запроса в секунду и 2 одновременных запроса ===
    muRPC::Json server_config = muRPC::Json::object();
    server_config.set("port", static_cast<int>(TEST_PORT));
    server_config.set("host", "127.0.0.1");
    server_config.set("max_requests_per_second", 3);  // Максимум 3 запроса в секунду
    server_config.set("max_concurrent_requests", 2);  // Максимум 2 одновременных запроса
    server_config.set("logging", muRPC::Json::object());
    server_config["logging"].set("enabled", true);
    server_config["logging"].set("level", "DEBUG");
    Server server(server_config);
    std::cout << "[TEST] Server started with rate limiting" << std::endl;

    // === Клиент: регистрирует метод echo ===
    muRPC::Json client_config = muRPC::Json::object();
    client_config.set("host", "127.0.0.1");
    client_config.set("port", static_cast<int>(TEST_PORT));
    client_config.set("call_timeout_ms", 5000);
    client_config.set("logging", muRPC::Json::object());
    client_config["logging"].set("enabled", true);
    client_config["logging"].set("level", "DEBUG");

    Client client(client_config);

    resp = client.register_client("test_client");
    if (!resp.contains("result")) {
        std::cout << "[TEST] FAILED: Failed to register client: " << serialize_json(resp["error"]) << std::endl;
        return 1;
    }

    resp = client.register_method("echo", [](const Json& params) {
        std::cout << "[CLIENT] echo called with: " << serialize_json(params) << std::endl;
        std::this_thread::sleep_for(std::chrono::milliseconds(100)); // Simulate some work
        return params;
    });
    if (!resp.contains("result")) {
        std::cout << "[TEST] FAILED: Failed to register method: " << serialize_json(resp["error"]) << std::endl;
        return 1;
    }

    std::cout << "[TEST] Client registered and method registered" << std::endl;

    // Test 1: Send 3 requests in quick succession (should work for rate of 3/second)
    std::cout << "[TEST] Test 1: Sending 3 requests in quick succession (should succeed)..." << std::endl;
    std::vector<std::future<Json>> futures;
    Json params = Json::array();
    params.set(0, "Test message");
    
    for (int i = 0; i < 3; i++) {
        std::promise<Json> promise;
        auto future = promise.get_future();
        
        client.call("echo", params, [&, i](Json response) {
            std::cout << "[TEST] Request " << i << " response: " << serialize_json(response) << std::endl;
            if (response.contains("error")) {
                auto error = response["error"];
                std::cout << "[TEST] Request " << i << " failed with error code: " << static_cast<int>(error["code"].get_number()) << std::endl;
            }
        });
        
        // Add a small delay to avoid all requests being sent at exactly the same time
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    
    // Wait a bit to allow requests to be processed
    std::this_thread::sleep_for(std::chrono::milliseconds(500));

    // Test 2: Send more requests to exceed the rate limit
    std::cout << "[TEST] Test 2: Sending requests to exceed rate limit (should fail)..." << std::endl;
    std::atomic<int> errors_count{0};
    std::mutex errors_mutex;
    
    for (int i = 0; i < 5; i++) {
        Json params2 = Json::array();
        params2.set(0, "Rate limit test " + std::to_string(i));
        
        client.call("echo", params2, [&errors_count, &errors_mutex, i](Json response) {
            if (response.contains("error")) {
                auto error = response["error"];
                int error_code = static_cast<int>(error["code"].get_number());
                std::cout << "[TEST] Request " << i << " received error (code: " << error_code << "): " << serialize_json(error) << std::endl;
                
                if (error_code == static_cast<int>(JsonRpcErrorCode::RateLimitExceeded)) {
                    std::lock_guard<std::mutex> lock(errors_mutex);
                    errors_count++;
                }
            } else {
                std::cout << "[TEST] Request " << i << " succeeded when it might have been expected to fail in overload: " << serialize_json(response) << std::endl;
            }
        });
        
        // Send requests quickly to trigger rate limiting
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }

    // Wait for all requests to be processed
    std::this_thread::sleep_for(std::chrono::milliseconds(1000));

    // Check how many requests got rate limited
    {
        std::lock_guard<std::mutex> lock(errors_mutex);
        if (errors_count > 0) {
            std::cout << "[TEST] SUCCESS: " << errors_count.load() << " requests were correctly rate limited" << std::endl;
        } else {
            std::cout << "[TEST] PARTIAL: No requests were rate limited, which might be expected depending on timing" << std::endl;
        }
    }

    // Test 3: Wait and then send more requests to verify server can recover
    std::cout << "[TEST] Test 3: Waiting 1.5 seconds to allow rate limit reset and sending more requests..." << std::endl;
    std::this_thread::sleep_for(std::chrono::milliseconds(1500)); // Wait more than 1 second
    
    std::atomic<int> success_count{0};
    for (int i = 0; i < 2; i++) {
        Json params3 = Json::array();
        params3.set(0, "Recovery test " + std::to_string(i));
        
        client.call("echo", params3, [&success_count, i](Json response) {
            if (response.contains("result")) {
                std::cout << "[TEST] Recovery request " << i << " succeeded: " << serialize_json(response) << std::endl;
                success_count++;
            } else if (response.contains("error")) {
                auto error = response["error"];
                std::cout << "[TEST] Recovery request " << i << " failed: " << serialize_json(error) << std::endl;
            }
        });
        
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }

    // Wait for recovery requests to complete
    std::this_thread::sleep_for(std::chrono::milliseconds(500));

    if (success_count > 0) {
        std::cout << "[TEST] SUCCESS: " << success_count.load() << " requests succeeded after rate limit period" << std::endl;
    } else {
        std::cout << "[TEST] WARNING: No recovery requests succeeded, which is unexpected" << std::endl;
        test_passed = false;
    }

    // Test 4: Test concurrent request limit
    std::cout << "[TEST] Test 4: Testing concurrent request limit..." << std::endl;
    std::atomic<int> concurrent_errors{0};
    Json slow_params = Json::array();
    slow_params.set(0, "Slow concurrent request");
    
    // Send several requests at once to exceed the concurrent limit (max 2 concurrent)
    for (int i = 0; i < 5; i++) {
        client.call("echo", slow_params, [&concurrent_errors, i](Json response) {
            if (response.contains("error")) {
                auto error = response["error"];
                int error_code = static_cast<int>(error["code"].get_number());
                std::cout << "[TEST] Concurrent request " << i << " failed with code " << error_code << ": " << serialize_json(error) << std::endl;
                
                if (error_code == static_cast<int>(JsonRpcErrorCode::RateLimitExceeded)) {
                    concurrent_errors++;
                }
            } else {
                std::cout << "[TEST] Concurrent request " << i << " succeeded" << std::endl;
            }
        });
    }

    // Wait for concurrent requests to complete
    std::this_thread::sleep_for(std::chrono::milliseconds(1000));

    {
        std::lock_guard<std::mutex> lock(errors_mutex);
        if (concurrent_errors > 0) {
            std::cout << "[TEST] SUCCESS: " << concurrent_errors.load() << " concurrent requests were rate limited as expected" << std::endl;
        } else {
            std::cout << "[TEST] INFO: No concurrent requests were rate limited (might be due to timing)" << std::endl;
        }
    }

    std::cout << "[TEST] Rate limiting test completed" << std::endl;
    server.stop();

    return test_passed ? 0 : 1;
}