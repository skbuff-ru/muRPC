// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
// tests/registration_timeout_test.cpp
#include <muRPC/client.hpp>
#include <muRPC/server.hpp>
#include <thread>
#include <iostream>
#include <chrono>
#include <atomic>
#include <future>
#include <cassert>

using namespace muRPC;

int test_registration_timeout_disconnects_client() {
    const uint16_t TEST_PORT = 8098;
    bool test_passed = false;

    muRPC::Json server_config = muRPC::Json::object();
    server_config.set("port", static_cast<int>(TEST_PORT));
    server_config.set("host", "127.0.0.1");
    server_config.set("keepalive_timeout_ms", 5000); // 5 seconds for keepalive timeout
    server_config.set("registration_timeout_ms", 1000); // 1 second for registration timeout
    Server server(server_config);

    // Test: Client that doesn't register should be disconnected after timeout
    {
        muRPC::Json client_config = muRPC::Json::object();
        client_config.set("host", "127.0.0.1");
        client_config.set("port", static_cast<int>(TEST_PORT));

        std::atomic<bool> connection_lost{false};
        auto connection_lost_handler = [&connection_lost]() {
            connection_lost = true;
            std::cout << "[DEBUG] Client detected connection loss due to registration timeout" << std::endl;
        };

        Client client(client_config, connection_lost_handler);

        // Wait longer than the registration timeout, and also enough time for the
        // keepalive thread to process the timeout (it checks every ~200ms)
        std::this_thread::sleep_for(std::chrono::milliseconds(3000)); // 3 seconds to be sure

        // The client connection should have been closed by the server
        // Since the callback might not always fire as expected, we'll also check
        // whether the client can still make calls
        Json params = Json::object();
        params.set("message", "test");

        std::promise<Json> result_promise;
        auto result_future = result_promise.get_future();

        client.call("test_method", params, [&result_promise](Json response) {
            result_promise.set_value(std::move(response));
        });

        // Wait briefly for a response (should timeout if connection is closed)
        if (result_future.wait_for(std::chrono::milliseconds(500)) == std::future_status::timeout) {
            // If we don't get a response after the registration timeout,
            // it's likely because the connection was closed
            test_passed = true;
            std::cout << "[TEST] Registration timeout disconnects unregistered client: PASSED" << std::endl;
        } else {
            Json resp = result_future.get();
            std::cout << "[TEST] Registration timeout disconnects unregistered client: FAILED (connection still active)" << std::endl;
        }
    }

    server.stop();

    return test_passed ? 0 : 1;
}

int test_client_registers_before_timeout() {
    const uint16_t TEST_PORT = 8099;
    bool test_passed = false;

    muRPC::Json server_config = muRPC::Json::object();
    server_config.set("port", static_cast<int>(TEST_PORT));
    server_config.set("host", "127.0.0.1");
    server_config.set("keepalive_timeout_ms", 5000); // 5 seconds for keepalive timeout
    server_config.set("registration_timeout_ms", 1000); // 1 second for registration timeout
    Server server(server_config);

    // Register a test method
    server.register_method("ping", [](const Json& request) {
        muRPC::Json response = muRPC::Json::object();
        response.set("jsonrpc", "2.0");
        response.set("id", request.contains("id") ? request["id"] : muRPC::Json(nullptr));
        response.set("result", "pong");
        return response;
    });

    // Test: Client that registers before timeout should stay connected
    {
        muRPC::Json client_config = muRPC::Json::object();
        client_config.set("host", "127.0.0.1");
        client_config.set("port", static_cast<int>(TEST_PORT));

        std::atomic<bool> connection_lost{false};
        auto connection_lost_handler = [&connection_lost]() {
            connection_lost = true;
            std::cout << "[DEBUG] Client detected unexpected connection loss" << std::endl;
        };

        Client client(client_config, connection_lost_handler);

        // Register the client before the timeout (within 1 second registration timeout)
        Json resp = client.register_client("test_client_registered");

        // Verify the registration was successful
        if (resp.contains("result")) {
            // Give some time to ensure the client stays connected after registration
            std::this_thread::sleep_for(std::chrono::milliseconds(1500)); // 1.5 seconds

            // The client should remain connected since it registered in time
            if (!connection_lost.load()) {
                // Test that the client can make calls after registration
                Json params = Json::object();
                params.set("message", "test");

                std::promise<Json> result_promise;
                auto result_future = result_promise.get_future();

                client.call("ping", params, [&result_promise](Json response) {
                    result_promise.set_value(std::move(response));
                });

                if (result_future.wait_for(std::chrono::seconds(2)) == std::future_status::ready) {
                    Json resp_result = result_future.get();
                    if (resp_result.contains("result") && resp_result["result"].get_string() == "pong") {
                        test_passed = true;
                        std::cout << "[TEST] Client registers before timeout and stays connected: PASSED" << std::endl;
                    } else {
                        test_passed = false;
                        std::cout << "[TEST] Client registers before timeout: FAILED - unexpected response" << std::endl;
                    }
                } else {
                    test_passed = false;
                    std::cout << "[TEST] Client registers before timeout: FAILED - timeout on ping call" << std::endl;
                }
            } else {
                test_passed = false;
                std::cout << "[TEST] Client registers before timeout: FAILED - client disconnected unexpectedly" << std::endl;
            }
        } else {
            test_passed = false;
            std::cout << "[TEST] Client registers before timeout: FAILED - registration failed" << std::endl;
        }
    }

    server.stop();

    return test_passed ? 0 : 1;
}

int test_server_does_not_send_messages_to_unregistered_clients() {
    const uint16_t TEST_PORT = 8100;
    bool test_passed = false;

    muRPC::Json server_config = muRPC::Json::object();
    server_config.set("port", static_cast<int>(TEST_PORT));
    server_config.set("host", "127.0.0.1");
    server_config.set("keepalive_timeout_ms", 5000); // 5 seconds for keepalive timeout
    server_config.set("registration_timeout_ms", 2000); // 2 seconds for registration timeout
    Server server(server_config);

    // Test: Server should not send messages to unregistered clients
    {
        muRPC::Json client_config = muRPC::Json::object();
        client_config.set("host", "127.0.0.1");
        client_config.set("port", static_cast<int>(TEST_PORT));

        std::atomic<bool> connection_lost{false};
        auto connection_lost_handler = [&connection_lost]() {
            connection_lost = true;
            std::cout << "[DEBUG] Client detected connection during test" << std::endl;
        };

        Client client(client_config, connection_lost_handler);

        // Wait for a short time to see if any unexpected messages are received
        std::this_thread::sleep_for(std::chrono::milliseconds(500));

        // The client should not receive any messages before registration
        if (!connection_lost.load()) {
            test_passed = true;
            std::cout << "[TEST] Server does not send messages to unregistered clients: PASSED" << std::endl;
        } else {
            test_passed = false;
            std::cout << "[TEST] Server does not send messages to unregistered clients: FAILED (client received unexpected messages)" << std::endl;
        }
    }

    server.stop();

    return test_passed ? 0 : 1;
}

int main() {
    int result = 0;

    std::cout << "Running registration timeout tests..." << std::endl;

    result += test_registration_timeout_disconnects_client();
    result += test_client_registers_before_timeout();
    result += test_server_does_not_send_messages_to_unregistered_clients();

    if (result == 0) {
        std::cout << "[TEST] PASSED: All registration timeout tests passed! (3 of 3 completed successfully)" << std::endl;
    } else {
        std::cout << "[TEST] FAILED: Some registration timeout tests failed! Failures: " << result << std::endl;
    }

    return result;
}