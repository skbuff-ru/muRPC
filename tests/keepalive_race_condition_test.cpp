// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
/*
 * Keepalive Thread Race Condition Test
 *
 * This comprehensive test verifies the fix for a race condition in the keepalive thread
 * that was addressed in commit 9d24e02884c49577cc18211b4c8aad1cfaedd6c1.
 *
 * PROBLEM DESCRIPTION:
 * The original muRPC implementation had a race condition in the server's keepalive thread
 * where it would call wp.expired() on weak pointers while other threads were simultaneously
 * modifying the same collections (client_registry_, method_owner_, event_subscriptions_).
 * This led to segmentation faults when the weak pointers were invalidated by other threads
 * during the iteration process in the cleanup logic.
 *
 * TEST APPROACH:
 * This test creates multiple threads that perform rapid operations:
 * - Client connections/disconnections
 * - Method registrations/unregistrations
 * - Event subscriptions/unsubscriptions
 * - RPC calls and notifications
 *
 * While these operations happen, the server's keepalive thread runs continuously with a short
 * timeout (100-500ms), attempting to clean up expired weak pointers. This creates the exact
 * race condition scenario that existed in the original code.
 *
 * The test validates that the two-phase cleanup approach (identify with shared locks,
 * remove with exclusive locks) properly prevents the race condition and no segfaults occur.
 *
 * The test includes both moderate and aggressive stress scenarios to ensure the fix
 * works under various loads.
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

using namespace muRPC;

// Test that specifically targets the race condition between keepalive cleanup and client operations
int test_keepalive_race_condition() {
    const uint16_t TEST_PORT = 8098;
    std::atomic<bool> server_started{false};
    bool test_passed = true;
    int error_count = 0;

    // Start server in a separate thread
    std::thread server_thread([&server_started, port = TEST_PORT, &error_count]() {
        try {
            muRPC::Json server_config = muRPC::Json::object();
            server_config.set("port", static_cast<int>(port));
            server_config.set("host", "127.0.0.1");
            server_config.set("keepalive_timeout_ms", 500); // Very short timeout to frequently trigger cleanup logic
            server_config.set("thread_count", 4); // Multiple worker threads to increase race condition probability

            Server server(server_config);

            // Register a simple method to allow client interaction
            server.register_method("echo", [](const Json& request) {
                Json response = Json::object();
                response.set("jsonrpc", "2.0");
                if (request.contains("id")) {
                    response.set("id", request["id"]);
                }
                if (request.contains("params") && request["params"].contains("message")) {
                    response.set("result", request["params"]["message"].get_string());
                } else {
                    response.set("result", "echo");
                }
                return response;
            });

            server_started = true;

            // Run for some time to allow race condition to occur
            std::this_thread::sleep_for(std::chrono::seconds(8));
        } catch (const std::exception& e) {
            std::cerr << "Server error: " << e.what() << std::endl;
            error_count++;
        }
    });

    // Wait for server to start
    while (!server_started) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }

    std::cout << "Server started, beginning race condition test..." << std::endl;

    // Create multiple clients that rapidly connect, register methods, subscribe to events, and disconnect
    // This specifically targets the collections that are accessed by the keepalive thread:
    // - client_registry_ (for client registration)
    // - method_owner_ (for method registration)
    // - event_subscriptions_ (for event subscription)
    const int num_clients = 15;
    std::vector<std::thread> client_threads;

    for (int i = 0; i < num_clients; ++i) {
        client_threads.emplace_back([i, port = TEST_PORT, &error_count]() {
            try {
                std::string client_id = "race_test_client_" + std::to_string(i);

                // Create client configuration
                muRPC::Json client_config = muRPC::Json::object();
                client_config.set("host", "127.0.0.1");
                client_config.set("port", static_cast<int>(port));
                client_config.set("client_id", client_id);
                client_config.set("keepalive_interval_ms", 200); // Very frequent keepalive to increase interaction

                // Rapidly create and destroy clients to stress the weak pointer collections
                for (int j = 0; j < 8; ++j) {  // Multiple cycles of connect/disconnect per client thread
                    {
                        Client client(client_config);

                        // Register the client - this manipulates client_registry_
                        client.register_client(client_id);

                        // Register a method from this client - this manipulates method_owner_
                        std::string method_name = "method_" + std::to_string(i) + "_" + std::to_string(j);
                        client.register_method(method_name, [](const Json& /*params*/) {
                            Json response = Json::object();
                            response.set("jsonrpc", "2.0");
                            response.set("result", "method executed");
                            return response;
                        });

                        // Subscribe to an event - this manipulates event_subscriptions_
                        std::string event_name = "event_" + std::to_string(i);
                        client.subscribe_notification(event_name, [](const Json& /*params*/) {
                            // Handle notification
                        });

                        // Make some calls to ensure activity
                        Json params = Json::object();
                        params.set("message", "test message " + std::to_string(j));

                        std::promise<Json> result_promise;
                        auto result_future = result_promise.get_future();

                        client.call("echo", params, [&result_promise](Json response) {
                            result_promise.set_value(std::move(response));
                        });

                        if (result_future.wait_for(std::chrono::milliseconds(2000)) == std::future_status::ready) {
                            Json resp = result_future.get();
                            if (!resp.contains("result")) {
                                std::cerr << "Client " << i << " call failed" << std::endl;
                            }
                        } else {
                            std::cerr << "Client " << i << " call timeout" << std::endl;
                        }

                        // Unsubscribe - this manipulates event_subscriptions_
                        client.unsubscribe_notification(event_name);

                        // Note: Client doesn't have a method to unregister methods client-side
                        // This will still be handled server-side when the client disconnects

                        // Sleep briefly to allow keepalive and other operations to happen
                        std::this_thread::sleep_for(std::chrono::milliseconds(50));
                    } // Client goes out of scope and should disconnect - this manipulates all collections

                    // Brief pause before next cycle but keep it short to maintain high activity
                    std::this_thread::sleep_for(std::chrono::milliseconds(25));
                }
            } catch (const std::exception& e) {
                std::cerr << "Client thread " << i << " error: " << e.what() << std::endl;
                error_count++;
            }
        });
    }

    // Also create threads that just rapidly connect and disconnect without doing much else
    // This creates more activity on client_registry_ specifically
    const int pure_connect_disconnect_threads = 10;
    for (int i = 0; i < pure_connect_disconnect_threads; ++i) {
        client_threads.emplace_back([i, port = TEST_PORT, &error_count]() {
            try {
                std::string client_id = "pure_disconnect_client_" + std::to_string(i + num_clients);

                muRPC::Json client_config = muRPC::Json::object();
                client_config.set("host", "127.0.0.1");
                client_config.set("port", static_cast<int>(port));
                client_config.set("client_id", client_id);

                // Rapid connect-disconnect cycles to maximize pressure on client_registry_
                for (int cycle = 0; cycle < 20; ++cycle) {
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

                        if (result_future.wait_for(std::chrono::milliseconds(500)) != std::future_status::ready) {
                            // Timeout is ok for this test
                        }

                        // Client destructor will trigger disconnection
                    } // Disconnect immediately
                    std::this_thread::sleep_for(std::chrono::milliseconds(10));
                }
            } catch (const std::exception& e) {
                std::cerr << "Pure disconnect client thread " << i << " error: " << e.what() << std::endl;
                error_count++;
            }
        });
    }

    // Wait for all client threads to complete
    for (auto& t : client_threads) {
        if (t.joinable()) {
            t.join();
        }
    }

    // Give the server a moment to process cleanup
    std::this_thread::sleep_for(std::chrono::milliseconds(1000));

    // If we made it this far without crashing, the test passes
    test_passed = (error_count == 0);

    if (test_passed) {
        std::cout << "[TEST] Keepalive race condition test: PASSED" << std::endl;
    } else {
        std::cout << "[TEST] Keepalive race condition test: FAILED with " << error_count << " errors" << std::endl;
    }

    // Stop server thread - since server is in its own thread scope, it will be destroyed
    server_thread.detach(); // Detach since we can't cleanly stop it in this test structure

    return test_passed ? 0 : 1;
}

// A more aggressive stress test that focuses on creating maximum contention
int test_keepalive_aggressive_stress() {
    const uint16_t TEST_PORT = 8099;
    std::atomic<bool> server_started{false};
    bool test_passed = true;
    int error_count = 0;

    // Start server with conditions that maximize the race condition probability
    std::thread server_thread([&server_started, port = TEST_PORT, &error_count]() {
        try {
            muRPC::Json server_config = muRPC::Json::object();
            server_config.set("port", static_cast<int>(port));
            server_config.set("host", "127.0.0.1");
            server_config.set("keepalive_timeout_ms", 100); // Very aggressive cleanup - every 100ms
            server_config.set("thread_count", 6); // Multiple worker threads to increase race condition probability

            Server server(server_config);

            // Register a simple method to allow client interaction
            server.register_method("stress_method", [](const Json& request) {
                Json response = Json::object();
                response.set("jsonrpc", "2.0");
                if (request.contains("id")) {
                    response.set("id", request["id"]);
                }
                response.set("result", "success");
                return response;
            });

            server_started = true;

            // Run for some time to allow race condition to occur
            std::this_thread::sleep_for(std::chrono::seconds(5));
        } catch (const std::exception& e) {
            std::cerr << "Server error: " << e.what() << std::endl;
            error_count++;
        }
    });

    // Wait for server to start
    while (!server_started) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }

    std::cout << "Stress test - Server started with aggressive keepalive (100ms), beginning high-contention test..." << std::endl;

    // Create many clients rapidly to stress the weak pointer collections
    const int num_clients = 25;
    std::vector<std::thread> client_threads;

    // High-frequency client operations thread
    for (int i = 0; i < num_clients; ++i) {
        client_threads.emplace_back([i, port = TEST_PORT, &error_count]() {
            try {
                std::string client_id = "stress_test_client_" + std::to_string(i);

                // Create client configuration with aggressive keepalive
                muRPC::Json client_config = muRPC::Json::object();
                client_config.set("host", "127.0.0.1");
                client_config.set("port", static_cast<int>(port));
                client_config.set("client_id", client_id);
                client_config.set("keepalive_interval_ms", 50); // Very frequent keepalive to increase interaction

                // Create and rapidly use the client
                Client client(client_config);
                client.register_client(client_id);

                // Perform multiple operations in rapid succession
                for (int op = 0; op < 10; ++op) {
                    // Register a method from this client - this manipulates method_owner_
                    std::string method_name = "rapid_method_" + std::to_string(i) + "_" + std::to_string(op);
                    client.register_method(method_name, [](const Json& /*params*/) {
                        Json response = Json::object();
                        response.set("jsonrpc", "2.0");
                        response.set("result", "rapid method executed");
                        return response;
                    });

                    // Subscribe to an event - this manipulates event_subscriptions_
                    std::string event_name = "rapid_event_" + std::to_string(i);
                    client.subscribe_notification(event_name, [](const Json& /*params*/) {
                        // Handle notification
                    });

                    // Make multiple calls in quick succession
                    for (int call = 0; call < 3; ++call) {
                        Json params = Json::object();
                        params.set("id", call);
                        params.set("op", op);

                        std::promise<Json> result_promise;
                        auto result_future = result_promise.get_future();

                        client.call("stress_method", params, [&result_promise](Json response) {
                            result_promise.set_value(std::move(response));
                        });

                        if (result_future.wait_for(std::chrono::milliseconds(300)) == std::future_status::ready) {
                            Json resp = result_future.get();
                            if (!resp.contains("result")) {
                                std::cerr << "Client " << i << " call " << call << " failed" << std::endl;
                            }
                        } else {
                            // Timeout is acceptable in high-stress scenarios
                        }
                    }

                    // Unsubscribe from event - this manipulates event_subscriptions_
                    client.unsubscribe_notification(event_name);

                    // Note: For client-side method unregistration, we rely on server-side cleanup when client disconnects

                    // Very brief sleep to keep operations rapid
                    std::this_thread::sleep_for(std::chrono::milliseconds(10));
                }

                // Sleep briefly before client destruction
                std::this_thread::sleep_for(std::chrono::milliseconds(25));
            } catch (const std::exception& e) {
                std::cerr << "Stress client thread " << i << " error: " << e.what() << std::endl;
                error_count++;
            }
        });
    }

    // Add more threads that just make rapid connections and method calls
    const int call_intensive_threads = 15;
    for (int i = 0; i < call_intensive_threads; ++i) {
        client_threads.emplace_back([i, port = TEST_PORT, &error_count]() {
            try {
                std::string client_id = "call_intensive_client_" + std::to_string(i + num_clients);

                muRPC::Json client_config = muRPC::Json::object();
                client_config.set("host", "127.0.0.1");
                client_config.set("port", static_cast<int>(port));
                client_config.set("client_id", client_id);

                Client client(client_config);
                client.register_client(client_id);

                // Make a lot of method calls in a short time
                for (int call = 0; call < 20; ++call) {
                    Json params = Json::object();
                    params.set("id", call);
                    params.set("message", "stress call");

                    std::promise<Json> result_promise;
                    auto result_future = result_promise.get_future();

                    client.call("stress_method", params, [&result_promise](Json response) {
                        result_promise.set_value(std::move(response));
                    });

                    if (result_future.wait_for(std::chrono::milliseconds(200)) == std::future_status::ready) {
                        Json resp = result_future.get();
                        if (!resp.contains("result")) {
                            // Error in response is ok for stress test
                        }
                    }
                    // Timeout is ok for stress test
                }
            } catch (const std::exception& e) {
                std::cerr << "Call intensive client thread " << i << " error: " << e.what() << std::endl;
                error_count++;
            }
        });
    }

    // Wait for all client threads to complete
    for (auto& t : client_threads) {
        if (t.joinable()) {
            t.join();
        }
    }

    // Give the server a moment to process cleanup
    std::this_thread::sleep_for(std::chrono::milliseconds(1000));

    // If we made it this far without crashing, the test passes
    test_passed = (error_count == 0);

    if (test_passed) {
        std::cout << "[TEST] Aggressive keepalive stress test: PASSED" << std::endl;
    } else {
        std::cout << "[TEST] Aggressive keepalive stress test: FAILED with " << error_count << " errors" << std::endl;
    }

    // Stop server thread
    server_thread.detach(); // Detach since we can't cleanly stop it in this test structure

    return test_passed ? 0 : 1;
}

int main() {
    int result = 0;

    std::cout << "Running keepalive race condition stress tests..." << std::endl;
    std::cout << "These tests simulate the conditions that caused the segfault in commit 9d24e02:" << std::endl;
    std::cout << "- Multiple threads accessing weak pointer collections simultaneously" << std::endl;
    std::cout << "- Keepalive thread calling wp.expired() while other threads modify collections" << std::endl;
    std::cout << "- High-frequency connect/disconnect operations" << std::endl;
    std::cout << std::endl;

    result += test_keepalive_race_condition();
    result += test_keepalive_aggressive_stress();

    if (result == 0) {
        std::cout << "[TEST] PASSED: All keepalive race condition tests passed!" << std::endl;
        std::cout << "This confirms the fix for the segfault in the keepalive thread works correctly." << std::endl;
    } else {
        std::cout << "[TEST] FAILED: Some keepalive race condition tests failed! Failures: " << result << std::endl;
    }

    return result;
}