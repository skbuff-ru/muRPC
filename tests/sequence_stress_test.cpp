// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
// tests/sequence_stress_test.cpp - Stress test for sequence handling
#include <muRPC/client.hpp>
#include <muRPC/server.hpp>
#include <thread>
#include <iostream>
#include <chrono>
#include <atomic>
#include <future>
#include <vector>
#include <mutex>
#include <algorithm>

using namespace muRPC;

// Function for stress test
bool run_stress_test() {
    const uint16_t TEST_PORT = 8097; // Use different port
    Json resp;

    std::cout << "\n=== Starting Stress Test for 20 seconds ===" << std::endl;

    // Counters for statistics
    std::atomic<uint64_t> sent_calls{0};
    std::atomic<uint64_t> received_responses{0};
    std::atomic<uint64_t> received_calls{0};
    std::atomic<uint64_t> call_failures{0};

    // Flags to control test flow
    std::atomic<bool> test_running{true};

    // === Server ===
    // Create config JSON as string
    std::string config = "{\"port\":" + std::to_string(TEST_PORT) + ",\"host\":\"127.0.0.1\"}";
    Server server(config);
    std::cout << "Server started" << std::endl;

    // === Client A: registers method to echo sequence numbers ===
    muRPC::Json config_a = muRPC::Json::object();
    config_a.set("host", "127.0.0.1");
    config_a.set("port", static_cast<int>(TEST_PORT));
    auto client_a = std::make_shared<Client>(config_a);

    resp = client_a->register_client("client_a");
    if (!resp.contains("result")) {
        std::cout << "[TEST] FAILED at " <<__LINE__<< ": Failed to register client: " << serialize_json(resp["error"]) << std::endl;
        return false;
    }

    resp = client_a->register_method("echo_sequence", [&received_calls](const Json& params) {
        ++received_calls;

        // Return the sequence number to be echoed back
        Json response = Json::array();
        response.set(0, static_cast<int64_t>(params[0].get_number()));  // original sequence
        response.set(1, static_cast<int64_t>(params[0].get_number() * 2));  // some processing (double the seq number)
        return response;
    });
    if (!resp.contains("result")) {
        std::cout << "[TEST] FAILED at " <<__LINE__<< ": Failed to register method: " << serialize_json(resp["error"]) << std::endl;
        return false;
    }

    std::cout << "[CLIENT A] Registered method and ready" << std::endl;

    // === Client B: makes calls continuously for 20 seconds ===
    muRPC::Json config_b = muRPC::Json::object();
    config_b.set("host", "127.0.0.1");
    config_b.set("port", static_cast<int>(TEST_PORT));
    Client client_b(config_b);
    resp = client_b.register_client("client_b");
    if (!resp.contains("result")) {
        std::cout << "[TEST] FAILED at " <<__LINE__<< ": Failed to register client: " << serialize_json(resp["error"]) << std::endl;
        return false;
    }

    // Keep references to ensure proper destruction order
    auto client_a_ref = client_a;

    std::cout << "[CLIENT B] Ready to make rapid calls" << std::endl;

    // Start time for the stress test
    // Start time for the stress test
    auto start_time = std::chrono::steady_clock::now();
    auto end_time_send_requests = start_time + std::chrono::seconds(19);  // Stop sending requests at 19s (1s before end)

    // Thread to make continuous calls
    // Track pending calls to know when all responses have been received
    std::atomic<uint64_t> pending_calls{0};

    // Limit concurrent calls to prevent overwhelming the system
    const int MAX_CONCURRENT_CALLS = 20;  // Use full thread pool capacity for maximum throughput

    std::thread call_thread([&client_b, &sent_calls, &received_responses, &call_failures, &pending_calls, end_time_send_requests, &test_running]() {
        uint64_t call_counter = 0;
        while (std::chrono::steady_clock::now() < end_time_send_requests && test_running.load()) {
            // Wait for a slot to be available (up to max concurrent calls)
            while (pending_calls.load() >= MAX_CONCURRENT_CALLS && test_running.load()) {
                std::this_thread::sleep_for(std::chrono::microseconds(100));  // Brief wait before checking again
            }
            
            if (!test_running.load()) break;  // Exit if test is stopped

            Json params = Json::array();
            params.set(0, static_cast<int64_t>(call_counter));  // use counter as sequence number

            // Record sent call
            sent_calls.fetch_add(1);
            pending_calls.fetch_add(1);  // Increment pending before making the call

            // Make asynchronous call
            client_b.call("echo_sequence", params, [&received_responses, &call_failures, &pending_calls](Json response) {
                if (response.contains("result")) {
                    received_responses.fetch_add(1);
                } else {
                    call_failures.fetch_add(1);
                }
                pending_calls.fetch_sub(1);  // Decrement when response is processed
            });

            call_counter++;

            // Small delay to maintain rate
            std::this_thread::sleep_for(std::chrono::microseconds(100));  // Small delay to allow processing
        }
    });

    // Wait until sending period is over (18 seconds)
    while (std::chrono::steady_clock::now() < end_time_send_requests) {
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }

    // Stop sending new requests, but continue to wait for all pending requests to complete
    test_running = false;
    
    // Now wait for any remaining requests to complete before proceeding with server shutdown
    // This ensures all in-flight requests get responses before the server stops
    std::cout << "All requests sent, waiting for " << pending_calls.load() << " pending calls to complete..." << std::endl;
    
    // Wait for all pending calls to finish - this is critical to prevent timeout errors
    // We'll wait until ALL pending calls are processed (not just for a time period)
    auto drain_start = std::chrono::steady_clock::now();
    auto max_drain_time = std::chrono::seconds(15);  // Maximum time to wait for drain
    
    while (pending_calls.load() > 0 && 
           (std::chrono::steady_clock::now() - drain_start) < max_drain_time) {
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    
    std::cout << "Drain completed after " 
              << std::chrono::duration_cast<std::chrono::milliseconds>(
                   std::chrono::steady_clock::now() - drain_start).count() 
              << "ms. Remaining pending calls: " << pending_calls.load() << std::endl;
    
    // Wait a bit more to ensure network responses have time to propagate
    if (pending_calls.load() == 0) {
        std::cout << "All pending calls completed, waiting additional 1 second for network propagation..." << std::endl;
        std::this_thread::sleep_for(std::chrono::milliseconds(1000));
    }

    // Wait for call thread to finish
    if (call_thread.joinable()) {
        call_thread.join();
    }

    // Wait for remaining responses with longer timeout to allow all in-flight requests to complete
    // This is critical - we must wait for all pending calls to be processed by the server and responses to return
    auto response_wait_start = std::chrono::steady_clock::now();
    auto response_wait_end = response_wait_start + std::chrono::seconds(15);  // Wait for 15 seconds for responses
    
    // Poll until all pending calls are resolved or timeout occurs
    while (std::chrono::steady_clock::now() < response_wait_end && pending_calls.load() > 0) {
        std::this_thread::sleep_for(std::chrono::milliseconds(50));  // Check every 50ms
    }
    
    std::cout << "Pending calls after response wait: " << pending_calls.load() << std::endl;
    
    // Additional wait to ensure all resources are properly cleaned up before stopping server
    if (pending_calls.load() > 0) {
        std::cout << "Still have " << pending_calls.load() << " pending calls, waiting longer..." << std::endl;
        // Wait a bit more if there are still pending calls
        std::this_thread::sleep_for(std::chrono::milliseconds(5000));
    }
    
    std::cout << "Final pending calls: " << pending_calls.load() << std::endl;

    // Stop clients
    client_a.reset();  // Explicitly reset client A
    // client_b will be destroyed when it goes out of scope

    // Properly stop the server
    server.stop();  // Explicitly stop the server

    // Print test statistics
    std::cout << "\n=== Stress Test Results ===" << std::endl;
    std::cout << "Duration: 20 seconds" << std::endl;
    std::cout << "Calls sent: " << sent_calls.load() << std::endl;
    std::cout << "Calls received by server: " << received_calls.load() << std::endl;
    std::cout << "Responses received: " << received_responses.load() << std::endl;
    std::cout << "Call failures: " << call_failures.load() << std::endl;

    // Calculate rate
    auto total_time = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - start_time
    ).count();

    double calls_per_second = (double)sent_calls.load() / ((double)total_time / 1000.0);
    std::cout << "Average calls per second: " << calls_per_second << std::endl;

    bool success = true;
    if ((double)received_responses.load() < (double)sent_calls.load() * (1 - 0.05)) { // Allow up to 5% failures
        std::cout << "[TEST] FAILED: Too many call failures!" << std::endl;
        success = false;
    } else {
        std::cout << "[TEST] PASSED: Stress test completed with acceptable failure rate!" << std::endl;
    }

    // Exit to prevent hanging on keepalive connections
    return success;
}

int main() {
    std::cout << "Starting sequence stress test..." << std::endl;

    // Run stress test
    bool stress_test_passed = run_stress_test();

    if (stress_test_passed) {
        std::cout << "\n[TEST] PASSED: Stress test passed!" << std::endl;
        return 0;
    } else {
        std::cout << "\n[TEST] FAILED: Stress test failed!" << std::endl;
        return 1;
    }
}