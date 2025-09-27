// examples/gpu_demo/gpu_kernels.cu
// SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
#include <cuda_runtime.h>
#include <vector>

// CUDA kernel for GPU computation
__global__ void gpu_compute_kernel(float* data, size_t size, int iterations) {
    unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    if (idx < size) {
        float val = data[idx];
        // Perform the computation for the specified number of iterations
        for (int i = 0; i < iterations; ++i) {
            val = val + 0.01f; // Simple addition per iteration
        }
        data[idx] = val;
    }
}

// C-style wrapper function for the GPU computation
extern "C" {
    void run_gpu_computation(float* data, size_t size, int iterations) {
        // Configure kernel launch parameters
        int blockSize = 256;
        int numBlocks = (size + blockSize - 1) / blockSize;

        // Launch the kernel
        gpu_compute_kernel<<<numBlocks, blockSize>>>(data, size, iterations);

        // Wait for the kernel to complete
        cudaDeviceSynchronize();

        // Check for kernel launch errors
        cudaError_t error = cudaGetLastError();
        if (error != cudaSuccess) {
            // Note: printf in CUDA kernels may not work in all contexts
            // For debugging purposes, we'll just return the error
        }
    }
}