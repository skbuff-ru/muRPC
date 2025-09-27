// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
// tests/sequence_simple_test.cpp - Simple sequence test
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

// Function for small test with sequence verification
bool run_small_test() {
    const uint16_t TEST_PORT = 8096; // Use different port
    const int NUM_CALLS = 10;
    Json resp;

    std::cout << "\n=== Starting Small Test with " << NUM_CALLS << " calls ===" << std::endl;

    // Vectors to store call and response sequences
    std::vector<int> sent_calls;
    std::vector<int> received_responses;
    std::vector<int> received_calls;

    std::mutex sent_calls_mutex;
    std::mutex received_responses_mutex;
    std::mutex received_calls_mutex;

    // Flags to indicate when tests are complete
    std::atomic<int> responses_received{0};
    std::atomic<int> calls_received{0};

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

    resp = client_a->register_method("echo_sequence", [&calls_received, &received_calls_mutex, &received_calls](const Json& params) {
        int seq_num = static_cast<int>(params[0].get_number());
        {
            std::lock_guard<std::mutex> lock(received_calls_mutex);
            received_calls.push_back(seq_num);
        }
        ++calls_received;

        std::cout << "[CLIENT A] Received call with sequence: " << seq_num
                  << ", params: " << serialize_json(params) << std::endl;

        // Return the sequence number to be echoed back
        Json response = Json::array();
        response.set(0, static_cast<int64_t>(seq_num));  // original sequence
        response.set(1, static_cast<int64_t>(seq_num * 2));  // some processing (double the seq number)
        return response;
    });
    if (!resp.contains("result")) {
        std::cout << "[TEST] FAILED at " <<__LINE__<< ": Failed to register method: " << serialize_json(resp["error"]) << std::endl;
        return false;
    }

    std::cout << "[CLIENT A] Registered method and ready" << std::endl;

    // === Client B: makes sequential calls and collects responses ===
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

    std::cout << "[CLIENT B] Ready to make calls" << std::endl;

    // Store expected sequence numbers to match with responses
    std::vector<std::future<void>> call_futures;

    // Make sequential calls from client B to client A
    for (int i = 1; i <= NUM_CALLS; ++i) {
        Json params = Json::array();
        params.set(0, static_cast<int64_t>(i));  // sequence number

        std::cout << "[CLIENT B] Making call " << i << std::endl;

        // Record sent call
        {
            std::lock_guard<std::mutex> lock(sent_calls_mutex);
            sent_calls.push_back(i);
        }

        // Create promise/future for this call
        std::promise<void> call_promise;
        auto call_future = call_promise.get_future();

        // Make asynchronous call
        std::shared_ptr<std::promise<void>> shared_promise = std::make_shared<std::promise<void>>(std::move(call_promise));
        client_b.call("echo_sequence", params, [i, &received_responses, &received_responses_mutex, &responses_received, shared_promise](Json response) {
            if (response.contains("result")) {
                int seq_num = static_cast<int>(response["result"][0].get_number());
                int processed = static_cast<int>(response["result"][1].get_number());

                std::cout << "[CLIENT B] Received response for original call " << i << " with seq: " << seq_num << ", processed: " << processed
                          << ", full response: " << serialize_json(response) << std::endl;

                {
                    std::lock_guard<std::mutex> lock(received_responses_mutex);
                    received_responses.push_back(seq_num);
                }

                ++responses_received;

                // Fulfill the promise
                shared_promise->set_value();
            } else {
                std::cout << "[CLIENT B] Error in response for call " << i
                          << ", full response: " << serialize_json(response) << std::endl;
                // Fulfill the promise anyway
                shared_promise->set_value();
            }
        });

        call_futures.push_back(std::move(call_future));
    }

    // Wait for all responses to be received
    std::cout << "Waiting for all responses..." << std::endl;
    for (auto& call_future : call_futures) {
        if (call_future.wait_for(std::chrono::seconds(20)) == std::future_status::timeout) {
            std::cerr << "[TEST] TIMEOUT waiting for response" << std::endl;
        }
    }

    // Wait a bit more to ensure all callbacks have executed
    std::this_thread::sleep_for(std::chrono::milliseconds(200));

    // Stop clients before accessing the data
    client_a.reset();  // Explicitly reset client A
    // client_b will be destroyed when it goes out of scope

    // Properly stop the server
    server.stop();  // Explicitly stop the server

    // Check sequences
    std::cout << "\n=== Small Test Sequence Verification ===" << std::endl;

    bool calls_sequence_ok = true;
    bool responses_sequence_ok = true;

    // Sort the received calls to check sequence
    {
        std::lock_guard<std::mutex> lock(received_calls_mutex);
        std::sort(received_calls.begin(), received_calls.end());
        std::cout << "Sent calls: ";
        for (int seq : sent_calls) std::cout << seq << " ";
        std::cout << std::endl;

        std::cout << "Received calls: ";
        for (int seq : received_calls) std::cout << seq << " ";
        std::cout << std::endl;

        if (received_calls.size() != sent_calls.size()) {
            std::cout << "FAILED: Different number of calls - sent: " << sent_calls.size()
                      << ", received: " << received_calls.size() << std::endl;
            calls_sequence_ok = false;
        } else {
            for (size_t i = 0; i < sent_calls.size(); ++i) {
                if (sent_calls[i] != received_calls[i]) {
                    std::cout << "FAILED: Call sequence mismatch at index " << i
                              << " - sent: " << sent_calls[i]
                              << ", received: " << received_calls[i] << std::endl;
                    calls_sequence_ok = false;
                    break;
                }
            }
        }
    }

    // Sort the received responses to check sequence
    {
        std::lock_guard<std::mutex> lock(received_responses_mutex);
        std::sort(received_responses.begin(), received_responses.end());
        std::cout << "Received responses: ";
        for (int seq : received_responses) std::cout << seq << " ";
        std::cout << std::endl;

        if (received_responses.size() != sent_calls.size()) {
            std::cout << "FAILED: Different number of responses - sent: " << sent_calls.size()
                      << ", received: " << received_responses.size() << std::endl;
            responses_sequence_ok = false;
        } else {
            for (size_t i = 0; i < sent_calls.size(); ++i) {
                if (sent_calls[i] != received_responses[i]) {
                    std::cout << "FAILED: Response sequence mismatch at index " << i
                              << " - sent: " << sent_calls[i]
                              << ", received: " << received_responses[i] << std::endl;
                    responses_sequence_ok = false;
                    break;
                }
            }
        }
    }

    std::cout << "\n=== Small Test Results ===" << std::endl;
    std::cout << "Calls sequence: " << (calls_sequence_ok ? "PASS" : "FAIL") << std::endl;
    std::cout << "Responses sequence: " << (responses_sequence_ok ? "PASS" : "FAIL") << std::endl;

    bool all_passed = calls_sequence_ok && responses_sequence_ok;
    if (all_passed) {
        std::cout << "[TEST] PASSED: Small test sequences verified correctly!" << std::endl;
    } else {
        std::cout << "[TEST] FAILED: Small test sequence verification failed!" << std::endl;
    }

    return all_passed;
}

int main() {
    std::cout << "Starting sequence simple test..." << std::endl;

    // Run small test first to verify basic functionality
    bool small_test_passed = run_small_test();

    if (small_test_passed) {
        std::cout << "\n[TEST] PASSED: Simple test passed!" << std::endl;
        return 0;
    } else {
        std::cout << "\n[TEST] FAILED: Simple test failed." << std::endl;
        return 1;
    }
}