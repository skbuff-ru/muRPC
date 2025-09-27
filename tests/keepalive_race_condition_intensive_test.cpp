// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
/*
 * Intensive Keepalive Thread Race Condition Test
 *
 * This test is designed to maximize the probability of reproducing the race condition
 * in the keepalive thread by creating maximum contention between threads.
 * 
 */

#include <muRPC/client.hpp>
#include <muRPC/server.hpp>
#include <thread>
#include <iostream>
#include <chrono>
#include <atomic>
#include <future>
#include <vector>
#include <memory>
#include <cassert>
#include <random>

using namespace muRPC;

// Intensive test that maximizes race condition probability
int test_keepalive_race_condition_intensive() {
    const uint16_t TEST_PORT = 8098;
    std::atomic<int> error_count{0};
    std::atomic<bool> test_running{true};

    // Wait a bit to ensure external server is running
    std::this_thread::sleep_for(std::chrono::milliseconds(1000));

    std::cout << "Server started, beginning INTENSIVE race condition test..." << std::endl;
    std::cout << "Creating maximum contention to trigger race condition!" << std::endl;

    // Create many clients that rapidly connect, register methods, subscribe to events, and disconnect
    const int num_clients = 25;  // Increased number of client threads
    std::vector<std::thread> client_threads;

    for (int i = 0; i < num_clients; ++i) {
        client_threads.emplace_back([i, &test_running, port = TEST_PORT, &error_count]() {
            try {
                std::mt19937 rng(static_cast<unsigned int>(std::chrono::steady_clock::now().time_since_epoch().count() + i));
                std::uniform_int_distribution<int> delay_dist(1, 10); // Random small delays
                std::string client_id = "intensive_test_client_" + std::to_string(i);

                // Create client configuration
                muRPC::Json client_config = muRPC::Json::object();
                client_config.set("host", "127.0.0.1");
                client_config.set("port", static_cast<int>(port));
                client_config.set("client_id", client_id);
                client_config.set("keepalive_interval_ms", 50); // Very frequent keepalive to increase interaction

                // Run for a specific duration doing rapid operations
                auto start_time = std::chrono::steady_clock::now();
                auto end_time = start_time + std::chrono::seconds(4); // Run for 4 seconds

                while (std::chrono::steady_clock::now() < end_time && test_running) {
                    {
                        Client client(client_config);

                        // Register the client - this manipulates client_registry_
                        client.register_client(client_id);

                        // Register multiple methods from this client - this manipulates method_owner_
                        std::vector<std::string> method_names;
                        for (int m = 0; m < 3; ++m) { // Register multiple methods per cycle
                            std::string method_name = "method_" + std::to_string(i) + "_" + std::to_string(m) + "_" + std::to_string(std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now().time_since_epoch()).count());
                            client.register_method(method_name, [](const Json& /*params*/) {
                                Json response = Json::object();
                                response.set("jsonrpc", "2.0");
                                response.set("result", "method executed");
                                return response;
                            });
                            method_names.push_back(method_name);
                        }

                        // Subscribe to multiple events - this manipulates event_subscriptions_
                        std::vector<std::string> event_names;
                        for (int e = 0; e < 3; ++e) { // Subscribe to multiple events per cycle
                            std::string event_name = "event_" + std::to_string(i) + "_" + std::to_string(e);
                            client.subscribe_notification(event_name, [](const Json& /*params*/) {
                                // Handle notification
                            });
                            event_names.push_back(event_name);
                        }

                        // Make several calls to ensure activity
                        for (int call = 0; call < 3; ++call) {
                            Json params = Json::object();
                            params.set("message", "test message " + std::to_string(call));

                            std::promise<Json> result_promise;
                            auto result_future = result_promise.get_future();

                            client.call("echo", params, [&result_promise](Json response) {
                                result_promise.set_value(std::move(response));
                            });

                            if (result_future.wait_for(std::chrono::milliseconds(500)) == std::future_status::ready) {
                                Json resp = result_future.get();
                                if (!resp.contains("result")) {
                                    std::cerr << "Client " << i << " call failed" << std::endl;
                                }
                            } else {
                                // Timeout is acceptable
                            }
                        }

                        // Unsubscribe from events - this manipulates event_subscriptions_
                        for (const auto& event_name : event_names) {
                            try {
                                client.unsubscribe_notification(event_name);
                            } catch (...) {
                                // Ignore unsubscribe errors during rapid operations
                            }
                        }

                        // Sleep briefly to allow keepalive and other operations to happen
                        std::this_thread::sleep_for(std::chrono::milliseconds(delay_dist(rng)));

                        // Explicitly destroy the client to ensure all resources are properly released
                        client.destroy();
                    } // Client goes out of scope

                    // Brief pause before next cycle but keep it short to maintain high activity
                    std::this_thread::sleep_for(std::chrono::milliseconds(1)); // Very short pause
                }
            } catch (const std::exception& e) {
                std::cerr << "Client thread " << i << " error: " << e.what() << std::endl;
                error_count++;
            }
        });
    }

    // Also create threads that just rapidly connect and disconnect without doing much else
    // This creates more activity on client_registry_ specifically
    const int pure_connect_disconnect_threads = 20;  // Increased number
    for (int i = 0; i < pure_connect_disconnect_threads; ++i) {
        client_threads.emplace_back([i, &test_running, port = TEST_PORT, &error_count]() {
            try {
                std::mt19937 rng(static_cast<unsigned int>(std::chrono::steady_clock::now().time_since_epoch().count() + i + 1000));
                std::uniform_int_distribution<int> delay_dist(1, 5); // Random small delays
                std::string client_id = "intensive_disconnect_client_" + std::to_string(i + num_clients);

                muRPC::Json client_config = muRPC::Json::object();
                client_config.set("host", "127.0.0.1");
                client_config.set("port", static_cast<int>(port));
                client_config.set("client_id", client_id);

                // Rapid connect-disconnect cycles to maximize pressure on client_registry_
                auto start_time = std::chrono::steady_clock::now();
                auto end_time = start_time + std::chrono::seconds(5); // Run for 5 seconds

                while (std::chrono::steady_clock::now() < end_time && test_running) {
                    {
                        Client client(client_config);
                        client.register_client(client_id);

                        // Make one quick call to register activity
                        Json params = Json::object();
                        params.set("message", "quick call");

                        std::promise<Json> result_promise;
                        auto result_future = result_promise.get_future();

                        client.call("echo", params, [&result_promise](Json response) {
                            result_promise.set_value(std::move(response));
                        });

                        if (result_future.wait_for(std::chrono::milliseconds(200)) != std::future_status::ready) {
                            // Timeout is ok for this test
                        }

                        // Explicitly destroy the client to ensure all resources are properly released
                        client.destroy();
                    } // Disconnect immediately
                    std::this_thread::sleep_for(std::chrono::milliseconds(delay_dist(rng)));
                }
            } catch (const std::exception& e) {
                std::cerr << "Pure disconnect client thread " << i << " error: " << e.what() << std::endl;
                error_count++;
            }
        });
    }

    // Run for 6 seconds to maximize opportunity for race condition
    std::this_thread::sleep_for(std::chrono::seconds(6));

    // Signal all threads to stop
    test_running = false;

    // Wait for all client threads to complete
    for (auto& t : client_threads) {
        if (t.joinable()) {
            t.join();
        }
    }

    int final_error_count = error_count.load();
    bool test_passed = (final_error_count == 0);

    if (test_passed) {
        std::cout << "[TEST] Intensive keepalive race condition test: PASSED (but race condition might not have triggered)" << std::endl;
    } else {
        std::cout << "[TEST] Intensive keepalive race condition test: FAILED with " << final_error_count << " errors" << std::endl;
    }

    return test_passed ? 0 : 1;
}

// Multiple runs test to increase probability of catching race condition
int test_multiple_runs() {
    std::cout << "Running multiple test iterations to increase race condition probability..." << std::endl;
    
    int failures = 0;
    const int num_runs = 10;  // Run the test multiple times
    
    for (int i = 0; i < num_runs; ++i) {
        std::cout << "Running iteration " << (i + 1) << " of " << num_runs << std::endl;
        int result = test_keepalive_race_condition_intensive();
        if (result != 0) {
            failures++;
            std::cout << "Race condition likely triggered in iteration " << (i + 1) << std::endl;
            break; // Stop after first failure
        }
        
        // Brief pause between runs to allow cleanup
        std::this_thread::sleep_for(std::chrono::milliseconds(500));
    }
    
    if (failures > 0) {
        std::cout << "Race condition test showed failure in " << failures << " out of " << num_runs << " runs" << std::endl;
    } else {
        std::cout << "All " << num_runs << " runs completed without detected failures" << std::endl;
    }
    
    return failures > 0 ? 1 : 0;
}

int main() {
    int result = 0;

    std::cout << "[TEST] WARNING: This test requires external server" << std::endl;
    std::cout << "Running INTENSIVE keepalive race condition stress tests..." << std::endl;

    result = test_multiple_runs();

    if (result == 0) {
        std::cout << "[PASSED] test passed." << std::endl;
    } else {
        std::cout << "[FAILED] test failed." << std::endl;
    }

    return result;
}
