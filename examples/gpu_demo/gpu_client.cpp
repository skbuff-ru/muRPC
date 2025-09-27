// examples/gpu_demo/gpu_client.cpp
// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
#include "muRPC/client.hpp"
#include <iostream>
#include <thread>
#include <chrono>
#include <vector>
#include <random>
#include <cuda_runtime.h>

// Function to print GPU information
void print_gpu_info() {
    int deviceCount = 0;
    cudaError_t error = cudaGetDeviceCount(&deviceCount);

    if (error != cudaSuccess) {
        std::cout << "CUDA error: " << cudaGetErrorString(error) << std::endl;
        return;
    }

    if (deviceCount == 0) {
        std::cout << "No CUDA-capable devices found!" << std::endl;
        return;
    }

    std::cout << "CUDA-capable devices found: " << deviceCount << std::endl;

    for (int i = 0; i < deviceCount; ++i) {
        cudaDeviceProp prop;
        cudaGetDeviceProperties(&prop, i);

        std::cout << "Device " << i << ": " << prop.name << std::endl;
        std::cout << "  Compute capability: " << prop.major << "." << prop.minor << std::endl;
        std::cout << "  Global memory: " << (prop.totalGlobalMem / (1024 * 1024)) << " MB" << std::endl;
        std::cout << "  Multiprocessors: " << prop.multiProcessorCount << std::endl;
        std::cout << "  Clock rate: " << prop.clockRate << " kHz" << std::endl;
        std::cout << "  Max threads per block: " << prop.maxThreadsPerBlock << std::endl;
        std::cout << "  Max block dimensions: " << prop.maxThreadsDim[0] << " x "
                  << prop.maxThreadsDim[1] << " x " << prop.maxThreadsDim[2] << std::endl;
        std::cout << "  Max grid dimensions: " << prop.maxGridSize[0] << " x "
                  << prop.maxGridSize[1] << " x " << prop.maxGridSize[2] << std::endl;
    }
}

// Declare the external C function
extern "C" {
    void run_gpu_computation(float* data, size_t size, int iterations);
}

// Function to perform actual GPU computation
std::vector<float> perform_gpu_computation(const std::vector<float>& input_data, int iterations) {
    size_t size = input_data.size();
    size_t bytes = size * sizeof(float);

    // Allocate device memory
    float *d_data;
    cudaMalloc(&d_data, bytes);

    // Copy input data to device
    cudaMemcpy(d_data, input_data.data(), bytes, cudaMemcpyHostToDevice);

    // Run the GPU computation using the kernel
    run_gpu_computation(d_data, size, iterations);

    // Copy result back to host
    std::vector<float> result(size);
    cudaMemcpy(result.data(), d_data, bytes, cudaMemcpyDeviceToHost);

    // Free device memory
    cudaFree(d_data);

    return result;
}

int main() {
    try {
        // Connect to the server (using the default port 8080 of the standard server)
        muRPC::Json config = muRPC::Json::object();
        config.set("host", "127.0.0.1");
        config.set("port", 8080);
        config.set("client_id", "gpu_client_1");

        muRPC::Client client(config.dump(), []() {
            std::cout << "Connection to server lost!" << std::endl;
        });

        // Print GPU information
        print_gpu_info();

        // Register this client with the server using the internal method
        // Use a unique ID based on timestamp to avoid conflicts
        auto now = std::chrono::high_resolution_clock::now();
        auto timestamp = std::chrono::duration_cast<std::chrono::milliseconds>(now.time_since_epoch()).count();
        std::string unique_client_id = "gpu_client_" + std::to_string(timestamp);

        auto reg_result = client.register_client(unique_client_id);
        std::cout << "Registration result: " << reg_result.dump() << std::endl;

        // Register a method to receive GPU computation requests
        client.register_method("execute_gpu_task", [&](const muRPC::Json& params) {
            std::cout << "Received GPU task request" << std::endl;

            // Extract parameters
            std::vector<float> input_data;
            if (params.contains("input_data") && params["input_data"].is_array()) {
                size_t array_size = params["input_data"].array_size();
                for (size_t i = 0; i < array_size; ++i) {
                    input_data.push_back(static_cast<float>(params["input_data"][i].get_number()));
                }
            }

            int iterations = 1000; // Default iterations
            if (params.contains("iterations")) {
                iterations = static_cast<int>(params["iterations"].get_number());
            }

            std::cout << "Processing request with " << input_data.size()
                      << " elements and " << iterations << " iterations" << std::endl;

            // Perform the GPU computation
            std::cout << "Performing GPU computation..." << std::endl;

            auto start_time = std::chrono::high_resolution_clock::now();
            auto result = perform_gpu_computation(input_data, iterations);
            auto end_time = std::chrono::high_resolution_clock::now();

            auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(end_time - start_time);
            std::cout << "GPU computation completed in " << duration.count() << " ms" << std::endl;

            // Prepare result
            muRPC::Json result_json = muRPC::Json::array();
            for (size_t i = 0; i < result.size(); ++i) {
                result_json.set(i, result[i]);
            }

            // Return result to the calling client
            muRPC::Json response = muRPC::Json::object();
            response.set("result", result_json);
            std::cout << "Sending response back to client" << std::endl;
            return response;
        });

        std::cout << "GPU client registered and waiting for tasks..." << std::endl;

        // Keep the client running
        while (true) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1000));
        }

    } catch (const std::exception& e) {
        std::cerr << "GPU client error: " << e.what() << std::endl;
        return 1;
    }

    return 0;
}
