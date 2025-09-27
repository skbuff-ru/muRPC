// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
// tests/keepalive_test.cpp
#include <muRPC/client.hpp>
#include <muRPC/server.hpp>
#include <thread>
#include <iostream>
#include <chrono>
#include <atomic>
#include <future>
#include <cassert>

using namespace muRPC;

int test_client_keepalive() {
    const uint16_t TEST_PORT = 8095;
    std::atomic<bool> server_started{false};
    bool test_passed = false;

    // Start server in a separate thread
    std::thread server_thread([&server_started, port = TEST_PORT]() {
        muRPC::Json server_config = muRPC::Json::object();
        server_config.set("port", static_cast<int>(port));
        server_config.set("host", "127.0.0.1");
        server_config.set("keepalive_timeout_ms", 3000); // 3 seconds timeout
        Server server(server_config);
        server_started = true;
        std::this_thread::sleep_for(std::chrono::seconds(8));
        // We will never get there. Main process will exit all threads.
        server.stop(); // Stop and wait server to finish. Or you can let the destructor do the job.
    });

    // Wait for server to start
    while (!server_started) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }

    // Test 1: Client with keepalive enabled
    {
        muRPC::Json client_config = muRPC::Json::object();
        client_config.set("host", "127.0.0.1");
        client_config.set("port", static_cast<int>(TEST_PORT));
        client_config.set("client_id", "test_client_keepalive");
        client_config.set("keepalive_interval_ms", 1000); // Send keepalive every 1 second

        std::atomic<bool> connection_lost{false};
        auto connection_lost_handler = [&connection_lost]() {
            connection_lost = true;
            std::cout << "[DEBUG] Client detected connection loss (unexpected for keepalive-enabled client)" << std::endl;
        };

        Client client(client_config, connection_lost_handler);

        // Give some time for the connection to be fully established and keepalive to start working
        std::this_thread::sleep_for(std::chrono::milliseconds(1000)); // Allow connection to establish

        // Give some time for the client to send multiple keepalive messages
        // With 1s keepalive interval, this allows for multiple keepalive messages to be sent
        std::this_thread::sleep_for(std::chrono::milliseconds(5000)); // 5 seconds

        // The client should still be connected since it's sending keepalive
        if (!connection_lost.load()) {
            test_passed = true;
            std::cout << "[TEST] Client keepalive functionality: PASSED" << std::endl;
        } else {
            test_passed = false;
            std::cout << "[TEST] Client keepalive functionality: FAILED (unexpected disconnection)" << std::endl;
        }
    }

    // Stop server
    server_thread.detach(); // Detach since we're not cleanly stopping the server

    return test_passed ? 0 : 1;
}

int test_client_keepalive_disabled() {
    const uint16_t TEST_PORT = 8096;
    std::atomic<bool> server_started{false};
    bool test_passed = false;
    std::atomic<bool> connection_lost{false};

    // Start server in a separate thread
    std::thread server_thread([&server_started, port = TEST_PORT]() {
        muRPC::Json server_config = muRPC::Json::object();
        server_config.set("port", static_cast<int>(port));
        server_config.set("host", "127.0.0.1");
        server_config.set("keepalive_timeout_ms", 1500); // 1.5 seconds timeout
        Server server(server_config);
        server_started = true;
        std::this_thread::sleep_for(std::chrono::seconds(3)); // Time, enought for test to finish.
        // We will never get there. Main process will exit all threads.
        server.stop(); // Stop and wait server to finish. Or you can let the destructor do the job.
    });

    // Wait for server to start
    while (!server_started) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }

    // Test 2: Client with keepalive disabled should be disconnected after timeout
    {
        muRPC::Json client_config = muRPC::Json::object();
        client_config.set("host", "127.0.0.1");
        client_config.set("port", static_cast<int>(TEST_PORT));
        client_config.set("client_id", "test_client_no_keepalive");
        client_config.set("keepalive_interval_ms", 0); // Disable keepalive

        // Create a connection lost handler to detect when the server disconnects the client
        auto connection_lost_handler = [&connection_lost]() {
            connection_lost = true;
            std::cout << "[DEBUG] Client detected connection loss" << std::endl;
        };

        Client client(client_config, connection_lost_handler);

        // Wait longer than the timeout (1.5 seconds)
        std::this_thread::sleep_for(std::chrono::milliseconds(3500)); // 3.5 seconds

        // Check if the connection was lost due to keepalive timeout
        if (connection_lost.load()) {
            test_passed = true;
            std::cout << "[TEST] Client keepalive disabled: PASSED (disconnection verified)" << std::endl;
        } else {
            test_passed = false;
            std::cout << "[TEST] Client keepalive disabled: FAILED (no disconnection detected)" << std::endl;
        }
    }

    // Stop server
    server_thread.detach(); // Detach since we're not cleanly stopping the server

    return test_passed ? 0 : 1;
}

int test_server_keepalive_timeout() {
    const uint16_t TEST_PORT = 8097;
    std::atomic<bool> server_started{false};
    bool test_passed = false;

    // Start server in a separate thread
    std::thread server_thread([&server_started, port = TEST_PORT]() {
        muRPC::Json server_config = muRPC::Json::object();
        server_config.set("port", static_cast<int>(port));
        server_config.set("host", "127.0.0.1");
        server_config.set("keepalive_timeout_ms", 1000); // 1 second timeout
        Server server(server_config);
        server_started = true;
        std::this_thread::sleep_for(std::chrono::seconds(3)); // Time, enought for test to finish.
        // We will never get there. Main process will exit all threads.
        server.stop(); // Stop and wait server to finish. Or you can let the destructor do the job.
    });

    // Wait for server to start
    while (!server_started) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }

    // Test 3: Client that doesn't send keepalive should be disconnected by server
    {
        muRPC::Json client_config = muRPC::Json::object();
        client_config.set("host", "127.0.0.1");
        client_config.set("port", static_cast<int>(TEST_PORT));
        client_config.set("client_id", "test_client_timeout");

        std::atomic<bool> connection_lost{false};
        auto connection_lost_handler = [&connection_lost]() {
            connection_lost = true;
            std::cout << "[DEBUG] Client detected connection loss due to timeout" << std::endl;
        };

        Client client(client_config, connection_lost_handler);

        // Wait longer than the timeout
        std::this_thread::sleep_for(std::chrono::milliseconds(3000)); // 3 seconds

        // The client connection should have been closed by the server
        if (connection_lost.load()) {
            test_passed = true;
            std::cout << "[TEST] Server keepalive timeout: VERIFIED" << std::endl;
        } else {
            test_passed = false;
            std::cout << "[TEST] Server keepalive timeout: FAILED (no disconnection detected)" << std::endl;
        }
    }

    // Stop server
    server_thread.detach(); // Detach since we're not cleanly stopping the server

    return test_passed ? 0 : 1;
}

// Testing that keepalive messages are handled properly by the server
int test_keepalive_handling_simple() {
    const uint16_t TEST_PORT = 8099;
    std::atomic<bool> server_started{false};
    bool test_passed = false;

    // Use the same approach as in client_interop_test to ensure proper server lifecycle
    std::thread server_thread([port = TEST_PORT, &server_started]() {
        muRPC::Json server_config = muRPC::Json::object();
        server_config.set("port", static_cast<int>(port));
        server_config.set("host", "127.0.0.1");
        server_config.set("keepalive_timeout_ms", 10000); // 10 seconds timeout to avoid disconnections during test
        Server server(server_config);
        
        // Register a test method
        server.register_method("ping", [](const Json& request) {
            muRPC::Json response = muRPC::Json::object();
            response.set("jsonrpc", "2.0");
            response.set("id", request.contains("id") ? request["id"] : muRPC::Json(nullptr));
            response.set("result", "pong");
            return response;
        });
        
        server_started = true;
        std::this_thread::sleep_for(std::chrono::seconds(3)); // Time, enought for test to finish.
        // We will never get there. Main process will exit all threads.
        server.stop(); // Stop and wait server to finish. Or you can let the destructor do the job.
    });
    
    // Wait for server to start properly
    while (!server_started) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }

    // Create client with keepalive enabled
    muRPC::Json client_config = muRPC::Json::object();
    client_config.set("host", "127.0.0.1");
    client_config.set("port", static_cast<int>(TEST_PORT));
    client_config.set("client_id", "test_keepalive_simple");
    client_config.set("keepalive_interval_ms", 1000); // Send keepalive every 1 second

    std::atomic<bool> connection_lost{false};
    auto connection_lost_handler = [&connection_lost]() {
        connection_lost = true;
        std::cout << "[DEBUG] Client detected connection loss during keepalive operations" << std::endl;
    };

    Client client(client_config, connection_lost_handler);

    // Register the client to establish connection
    client.register_client("test_keepalive_simple");
    
    // Give time for connection to be established and keepalive to start
    std::this_thread::sleep_for(std::chrono::milliseconds(2000)); // Wait for at least one keepalive to be sent 

    // Send a test call to ensure basic functionality works while keepalive is active
    Json params = Json::object();
    params.set("message", "test");
    
    std::promise<Json> result_promise;
    auto result_future = result_promise.get_future();

    client.call("ping", params, [&result_promise](Json response) {
        result_promise.set_value(std::move(response));
    });

    if (result_future.wait_for(std::chrono::seconds(10)) == std::future_status::ready) {
        Json resp = result_future.get();
        if (resp.contains("result") && resp["result"].get_string() == "pong") {
            if (!connection_lost.load()) {
                test_passed = true;
                std::cout << "[TEST] Keepalive handling with regular operations: PASSED" << std::endl;
            } else {
                test_passed = false;
                std::cout << "[TEST] Keepalive test: FAILED - unexpected disconnection during operations" << std::endl;
            }
        } else {
            test_passed = false;
            std::cout << "[TEST] Keepalive test: FAILED - unexpected response" << std::endl;
        }
    } else {
        test_passed = false;
        std::cout << "[TEST] Keepalive test: FAILED - timeout on ping call" << std::endl;
    }

    // Give some time before the server thread ends
    std::this_thread::sleep_for(std::chrono::milliseconds(1000));
    
    // We cannot cleanly stop the server, so we detach the thread
    server_thread.detach();

    return test_passed ? 0 : 1;
}

int main() {
    int result = 0;
    
    std::cout << "Running keepalive tests..." << std::endl;
    
    result += test_client_keepalive();
    result += test_client_keepalive_disabled();
    result += test_server_keepalive_timeout();
    result += test_keepalive_handling_simple();
    
    if (result == 0) {
        std::cout << "[TEST] PASSED: All keepalive tests passed! (4 of 4 completed successfully)" << std::endl;
    } else {
        std::cout << "[TEST] FAILED: Some keepalive tests failed! Failures: " << result << std::endl;
    }
    
    return result;
}
