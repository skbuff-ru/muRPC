// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
// tests/reconnect_same_client_id_test.cpp - Test to verify that clients can reconnect with same ID after disconnect
// This test verifies that clients and methods can be re-registered after a previous session with the same ID has disconnected
//
#include <muRPC/client.hpp>
#include <muRPC/server.hpp>
#include <thread>
#include <iostream>
#include <chrono>
#include <memory>
#include <future>

using namespace muRPC;

int main() {
    const uint16_t TEST_PORT = 8098; // Use a different port
    bool test_passed = true;
    std::string test_error;

    std::cout << "[TEST] Starting reconnection with same client ID test..." << std::endl;

    // Create server configuration
    muRPC::Json server_config = muRPC::Json::object();
    server_config.set("port", static_cast<int>(TEST_PORT));
    server_config.set("host", "127.0.0.1");
    Server server(server_config);
    std::cout << "[TEST] Server started" << std::endl;

    // Create client configuration template
    muRPC::Json client_config = muRPC::Json::object();
    client_config.set("host", "127.0.0.1");
    client_config.set("port", static_cast<int>(TEST_PORT));

    try {
        // First client session - registers client and method, then goes out of scope
        {
            Json resp;
            auto client_config_copy = client_config;
            auto client = std::make_shared<Client>(client_config_copy);

            // Register the client
            resp = client->register_client("test_client");
            if (!resp.contains("result")) {
                std::cout << "[TEST] FAILED at " <<__LINE__<< ": Failed to register client: " << serialize_json(resp["error"]) << std::endl;
                return 1;
            }
            std::cout << "[TEST] First client registered" << std::endl;

            // Register a method
            resp = client->register_method("test_method", [](const Json&) {
                Json response = Json::object();
                response.set("status", "first_client_response");
                return response;
            });
            if (!resp.contains("result")) {
                std::cout << "[TEST] FAILED at " <<__LINE__<< ": Failed to register method: " << serialize_json(resp["error"]) << std::endl;
                return 1;
            }
            std::cout << "[TEST] First client registered method" << std::endl;

            // Explicitly destroy the client to ensure all resources are cleaned up
            client->destroy();
        }

        std::cout << "[TEST] First client destroyed, waiting for potential cleanup..." << std::endl;
        
        // Wait a bit to allow for cleanup of the first client
        std::this_thread::sleep_for(std::chrono::milliseconds(200));

        // Second client session with the same ID - this should work without error
        // because the first session has expired
        {
            Json resp;
            auto client_config_copy = client_config;
            auto client = std::make_shared<Client>(client_config_copy);

            try {
                // This registration should succeed with the patch,
                // but would fail without the patch due to expired weak_ptr
                resp = client->register_client("test_client");
                if (!resp.contains("result")) {
                    std::cout << "[TEST] FAILED at " <<__LINE__<< ": Failed to register client: " << serialize_json(resp["error"]) << std::endl;
                    return 1;
                }
                std::cout << "[TEST] Second client registered successfully" << std::endl;

                // Register the same method name - should also succeed
                resp = client->register_method("test_method", [](const Json&) {
                    Json response = Json::object();
                    response.set("status", "second_client_response");
                    return response;
                });
                if (!resp.contains("result")) {
                    std::cout << "[TEST] FAILED at " <<__LINE__<< ": Failed to register method: " << serialize_json(resp["error"]) << std::endl;
                    return 1;
                }
                std::cout << "[TEST] Second client registered method successfully" << std::endl;

                // Try to make a call to ensure everything works
                std::promise<Json> call_promise;
                auto call_future = call_promise.get_future();

                Json params = Json::object();
                params.set("test", "value");

                client->call("test_method", params, [&call_promise](Json response) {
                    call_promise.set_value(std::move(response));
                });

                if (call_future.wait_for(std::chrono::milliseconds(2000)) == std::future_status::ready) {
                    Json response = call_future.get();
                    if (response.contains("result")) {
                        std::cout << "[TEST] Call succeeded with result: " << serialize_json(response) << std::endl;
                    } else {
                        test_error = "Call failed with error: " + serialize_json(response);
                        test_passed = false;
                    }
                } else {
                    test_error = "Call timeout";
                    test_passed = false;
                }

                // Explicitly destroy the client to ensure all resources are cleaned up
                client->destroy();
            } catch (const std::exception& e) {
                test_error = std::string("[TEST] Exception during second client registration: ") + e.what();
                test_passed = false;
            }
        }

        std::cout << "[TEST] Second client completed" << std::endl;
        
    } catch (const std::exception& e) {
        test_error = std::string("[TEST] Test failed with exception: ") + e.what();
        test_passed = false;
    }

    if (test_passed) {
        std::cout << "[TEST] PASSED: Reconnection with same client ID test passed!" << std::endl;
        return 0;
    } else {
        std::cerr << "[TEST] FAILED: " << test_error << std::endl;
        return 1;
    }
}
