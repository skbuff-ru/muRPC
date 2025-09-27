// tests/direct_json_fragmentation_test.cpp
// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
// Direct test to capture JSON message fragmentation by simulating the exact issue
// This test specifically verifies that the muRPC library handles JSON message fragmentation correctly
// when large payloads are sent over the network. It includes multiple test scenarios:
// 1. Rapid requests with varying sizes to increase chance of fragmentation
// 2. Very large messages that are likely to cause fragmentation
// 3. The exact issue scenario described in the problem statement
// 4. Stress test with mixed notifications and requests
// The test aims to reproduce and verify fixes for message fragmentation issues in multithreaded environments.
#include <muRPC/client.hpp>
#include <muRPC/server.hpp>
#include <thread>
#include <iostream>
#include <chrono>
#include <atomic>
#include <future>
#include <string>
#include <vector>
#include <algorithm>
#include <memory>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <cstring>

using namespace muRPC;

std::atomic<bool> test_error_detected{false};

// Function to log with thread safety
void log_message(const std::string& msg) {
    std::cout << msg << std::endl;
}

int main() {
    const uint16_t TEST_PORT = 8094;
    
    log_message("[DIRECT FRAGMENTATION TEST] Starting direct JSON fragmentation test...");

    // === Server ===
    muRPC::Json server_config = muRPC::Json::object();
    server_config.set("port", static_cast<int>(TEST_PORT));
    server_config.set("host", "127.0.0.1");
    server_config.set("thread_count", 4);
    server_config.set("max_message_size", 1024 * 1024);  // 1MB max message size
    Server server(server_config);

    log_message("[DIRECT FRAGMENTATION TEST] Server started");

    // Register a method that echoes back the received parameters
    server.register_method("fragmentation_test", [](const Json& request) {
        Json response = Json::object();
        response.set("jsonrpc", "2.0");
        if (request.contains("id")) {
            response.set("id", request["id"]);
        }
        response.set("result", "OK");
        return response;
    });

    log_message("[DIRECT FRAGMENTATION TEST] Registered test method on server");

    // === Client ===
    muRPC::Json client_config = muRPC::Json::object();
    client_config.set("host", "127.0.0.1");
    client_config.set("port", static_cast<int>(TEST_PORT));
    client_config.set("call_timeout_ms", 30000);  // 30 seconds timeout
    client_config.set("keepalive_interval_ms", 1000);
    Client client(client_config);

    Json resp = client.register_client("direct_test_client");
    if (!resp.contains("result")) {
        log_message("[DIRECT FRAGMENTATION TEST] FAILED: Failed to register client: " + serialize_json(resp["error"]));
        return 1;
    }

    log_message("[DIRECT FRAGMENTATION TEST] Client registered");

    // === Test 1: Send many rapid requests with varying sizes to increase chance of fragmentation ===
    log_message("[DIRECT FRAGMENTATION TEST] Starting rapid requests with varying sizes...");

    std::vector<std::future<Json>> futures;
    for (int i = 0; i < 100; ++i) {
        futures.push_back(std::async(std::launch::async, [&client, i]() {
            // Create messages of varying sizes to increase chance of fragmentation
            Json params = Json::object();
            
            // Vary the size of the message
            int num_attrs = (i % 10) * 5;  // 0 to 45 attributes
            for (int j = 0; j < num_attrs; ++j) {
                std::string key = "attr_" + std::to_string(j);
                // Vary the content length as well
                std::string value(10 + (j % 20), static_cast<char>('A' + (j % 26)));  // 10-30 chars
                params.set(key, value);
            }
            params.set("request_id", i);
            
            return client.call_sync("fragmentation_test", params);
        }));
    }

    // Wait for all responses
    int success_count = 0;
    int failure_count = 0;
    for (size_t i = 0; i < futures.size(); ++i) {
        try {
            Json result = futures[i].get();
            if (result.contains("result")) {
                success_count++;
            } else {
                failure_count++;
                if (result.contains("error")) {
                    log_message("[DIRECT FRAGMENTATION TEST] Request " + std::to_string(i) + 
                              " failed: " + serialize_json(result["error"]));
                }
            }
        } catch (const std::exception& e) {
            failure_count++;
            log_message("[DIRECT FRAGMENTATION TEST] Exception in request " + std::to_string(i) + 
                      ": " + std::string(e.what()));
            test_error_detected.store(true);
        }
    }

    log_message("[DIRECT FRAGMENTATION TEST] Rapid requests test: " + 
                std::to_string(success_count) + " successes, " + 
                std::to_string(failure_count) + " failures");

    // === Test 2: Send very large messages that are likely to cause fragmentation ===
    log_message("[DIRECT FRAGMENTATION TEST] Starting large message test...");

    std::vector<std::future<Json>> large_futures;
    for (int i = 0; i < 20; ++i) {
        large_futures.push_back(std::async(std::launch::async, [&client, i]() {
            // Create a large message that might cause fragmentation
            Json large_params = Json::object();
            
            // Add many parameters to make the message large
            for (int j = 0; j < 200; ++j) {
                std::string key = "large_attr_" + std::to_string(j);
                // Each value is 500 characters
                std::string value(500, static_cast<char>('X' + (j % 10)));  // Vary the character slightly
                large_params.set(key, value);
            }
            large_params.set("large_request_id", i);
            
            return client.call_sync("fragmentation_test", large_params);
        }));
    }

    // Wait for large message responses
    int large_success_count = 0;
    int large_failure_count = 0;
    for (size_t i = 0; i < large_futures.size(); ++i) {
        try {
            Json result = large_futures[i].get();
            if (result.contains("result")) {
                large_success_count++;
            } else {
                large_failure_count++;
                if (result.contains("error")) {
                    log_message("[DIRECT FRAGMENTATION TEST] Large request " + std::to_string(i) + 
                              " failed: " + serialize_json(result["error"]));
                }
            }
        } catch (const std::exception& e) {
            large_failure_count++;
            log_message("[DIRECT FRAGMENTATION TEST] Exception in large request " + std::to_string(i) + 
                      ": " + std::string(e.what()));
            test_error_detected.store(true);
        }
    }

    log_message("[DIRECT FRAGMENTATION TEST] Large message test: " + 
                std::to_string(large_success_count) + " successes, " + 
                std::to_string(large_failure_count) + " failures");

    // === Test 3: Simulate the exact issue from the problem description ===
    log_message("[DIRECT FRAGMENTATION TEST] Simulating the exact issue scenario...");

    // Create a message similar to the one in the problem description
    Json problem_params = Json::object();
    for (int i = 0; i <= 120; ++i) {  // Create many attributes like in the example
        std::string key = "Attr" + std::to_string(i);
        problem_params.set(key, std::string(40, 'M'));  // 40 M's like in the example
    }
    problem_params.set("description", "This mimics the exact issue from the problem statement");

    // Send multiple of these large messages rapidly
    std::vector<std::future<Json>> problem_futures;
    for (int i = 0; i < 10; ++i) {
        problem_futures.push_back(std::async(std::launch::async, [&client, &problem_params, i]() {
            Json modified_params = problem_params;
            modified_params.set("iteration", i);
            return client.call_sync("fragmentation_test", modified_params);
        }));
    }

    // Wait for problem scenario responses
    int problem_success_count = 0;
    int problem_failure_count = 0;
    for (size_t i = 0; i < problem_futures.size(); ++i) {
        try {
            Json result = problem_futures[i].get();
            if (result.contains("result")) {
                problem_success_count++;
            } else {
                problem_failure_count++;
                if (result.contains("error")) {
                    log_message("[DIRECT FRAGMENTATION TEST] Problem scenario request " + std::to_string(i) + 
                              " failed: " + serialize_json(result["error"]));
                }
            }
        } catch (const std::exception& e) {
            problem_failure_count++;
            log_message("[DIRECT FRAGMENTATION TEST] Exception in problem scenario request " + std::to_string(i) + 
                      ": " + std::string(e.what()));
            test_error_detected.store(true);
        }
    }

    log_message("[DIRECT FRAGMENTATION TEST] Problem scenario test: " + 
                std::to_string(problem_success_count) + " successes, " + 
                std::to_string(problem_failure_count) + " failures");

    // === Test 4: Stress test with notifications mixed with requests ===
    log_message("[DIRECT FRAGMENTATION TEST] Starting mixed notifications and requests stress test...");

    std::vector<std::thread> mixed_threads;
    const int num_threads = 10;
    std::atomic<int> ops_completed{0};

    for (int t = 0; t < num_threads; ++t) {
        mixed_threads.emplace_back([&client, t, &ops_completed]() {
            for (int i = 0; i < 50; ++i) {
                try {
                    if (i % 3 == 0) {
                        // Send notification
                        Json notify_params = Json::object();
                        notify_params.set("thread", t);
                        notify_params.set("notification_id", i);
                        client.notify("fragmentation_test", notify_params);
                    } else {
                        // Send request
                        Json req_params = Json::object();
                        req_params.set("thread", t);
                        req_params.set("request_id", i);
                        
                        Json result = client.call_sync("fragmentation_test", req_params);
                        if (!result.contains("result")) {
                            test_error_detected.store(true);
                        }
                    }
                    ops_completed.fetch_add(1);
                    
                    // Brief delay to allow more interleaving
                    std::this_thread::sleep_for(std::chrono::microseconds(100));
                } catch (const std::exception& e) {
                    test_error_detected.store(true);
                    log_message("[DIRECT FRAGMENTATION TEST] Exception in mixed thread " + 
                              std::to_string(t) + ", op " + std::to_string(i) + 
                              ": " + std::string(e.what()));
                }
            }
        });
    }

    // Wait for all mixed threads to complete
    for (auto& thread : mixed_threads) {
        if (thread.joinable()) {
            thread.join();
        }
    }

    log_message("[DIRECT FRAGMENTATION TEST] Mixed operations completed: " + 
                std::to_string(ops_completed.load()) + " operations");

    log_message("[DIRECT FRAGMENTATION TEST] All tests completed");
    log_message("[DIRECT FRAGMENTATION TEST] Summary - Rapid requests: " + 
                std::to_string(success_count) + "/" + std::to_string(success_count + failure_count) + 
                ", Large messages: " + std::to_string(large_success_count) + "/" + 
                std::to_string(large_success_count + large_failure_count) + 
                ", Problem scenario: " + std::to_string(problem_success_count) + "/" + 
                std::to_string(problem_success_count + problem_failure_count));

    if (test_error_detected.load()) {
        log_message("[DIRECT FRAGMENTATION TEST] ERROR DETECTED: JSON message fragmentation issue reproduced!");
        return 1;  // Return error code to indicate issue was detected
    } else {
        log_message("[DIRECT FRAGMENTATION TEST] No errors detected during test");
        return 0;
    }
}