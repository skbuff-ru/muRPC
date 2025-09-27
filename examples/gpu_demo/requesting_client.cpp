// examples/gpu_demo/requesting_client.cpp
// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
#include "muRPC/client.hpp"
#include <iostream>
#include <thread>
#include <chrono>
#include <vector>
#include <random>

int main() {
    try {
        // Connect to the server (using the default port 8080 of the standard server)
        muRPC::Json config = muRPC::Json::object();
        config.set("host", "127.0.0.1");
        config.set("port", 8080);
        config.set("client_id", "requesting_client_1");

        muRPC::Client client(config.dump(), []() {
            std::cout << "Connection to server lost!" << std::endl;
        });

        // Register this client with the server using the internal method
        // Use a unique ID based on timestamp to avoid conflicts
        auto now = std::chrono::high_resolution_clock::now();
        auto timestamp = std::chrono::duration_cast<std::chrono::milliseconds>(now.time_since_epoch()).count();
        std::string unique_client_id = "requesting_client_" + std::to_string(timestamp);

        auto reg_result = client.register_client(unique_client_id);
        std::cout << "Registration result: " << reg_result.dump() << std::endl;

        std::string client_id = unique_client_id;

        // Generate some sample data for GPU computation
        std::vector<float> input_data(100);  // Small dataset for initial testing
        std::random_device rd;
        std::mt19937 gen(rd());
        std::uniform_real_distribution<float> dis(0.0f, 1.0f);

        for (auto& val : input_data) {
            val = dis(gen);
        }

        std::cout << "Generated input data: ";
        for (size_t i = 0; i < std::min<size_t>(5, input_data.size()); ++i) {
            std::cout << input_data[i] << " ";
        }
        if (input_data.size() > 5) std::cout << "...";
        std::cout << std::endl;

        // Prepare input data as JSON array
        muRPC::Json input_json = muRPC::Json::array();
        for (size_t i = 0; i < input_data.size(); ++i) {
            input_json.set(i, input_data[i]);
        }

        // Prepare parameters for the GPU computation
        muRPC::Json params = muRPC::Json::object();
        params.set("input_data", input_json);
        params.set("iterations", 100);  // Small number of computation iterations for initial testing

        std::cout << "Requesting GPU computation directly from GPU client..." << std::endl;

        // Measure the total time for the request
        auto start_time = std::chrono::high_resolution_clock::now();

        // Call the GPU computation method directly
        auto result = client.call_sync("execute_gpu_task", params);

        auto end_time = std::chrono::high_resolution_clock::now();
        auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(end_time - start_time);

        std::cout << "Total request time: " << duration.count() << " ms" << std::endl;
        std::cout << "Received GPU computation result: " << result.dump() << std::endl;

        // Print the first few values of the result
        if (result.contains("result") && result["result"].is_array()) {
            auto result_array = result["result"];
            std::cout << "First few result values: ";
            size_t array_size = result_array.array_size();
            for (size_t i = 0; i < std::min<size_t>(5, array_size); ++i) {
                std::cout << result_array[i].get_number() << " ";
            }
            if (array_size > 5) std::cout << "...";
            std::cout << std::endl;
        }

    } catch (const std::exception& e) {
        std::cerr << "Requesting client error: " << e.what() << std::endl;
        return 1;
    }

    return 0;
}
