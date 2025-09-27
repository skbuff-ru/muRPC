# SPDX-License-Identifier: MIT
# SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru

# Set CUDA architectures to resolve CMP0104 warning
set(CMAKE_CUDA_ARCHITECTURES 75 80 86)

# Create executable targets for the GPU demo
add_executable(gpu_demo_requesting_client requesting_client.cpp)

# For the GPU client, we need to handle CUDA separately to avoid compiler flag conflicts
# First, define the CUDA language
enable_language(CUDA)

# Find CUDA package for modern CMake support
find_package(CUDAToolkit REQUIRED)

# Create the GPU client with both C++ and CUDA sources
add_executable(gpu_demo_gpu_client "")

# Add the source files
target_sources(gpu_demo_gpu_client PRIVATE
    gpu_client.cpp
    gpu_kernels.cu
)

# For the GPU client, we need to link against CUDA libraries
target_link_libraries(gpu_demo_gpu_client PRIVATE muRPC cepoll CUDA::cudart)
target_include_directories(gpu_demo_gpu_client PRIVATE ${CMAKE_SOURCE_DIR}/src/cepoll/include)

# Set CUDA properties to avoid compiler flag conflicts
set_target_properties(gpu_demo_gpu_client PROPERTIES
    CUDA_SEPARABLE_COMPILATION ON
    CUDA_RESOLVE_DEVICE_SYMBOLS ON
    CUDA_PROPAGATE_HOST_FLAGS OFF
)

# Set specific CUDA flags
set_target_properties(gpu_demo_gpu_client PROPERTIES
    CUDA_COMPILE_FEATURES ""
)

target_link_libraries(gpu_demo_requesting_client PRIVATE muRPC cepoll)
target_include_directories(gpu_demo_requesting_client PRIVATE ${CMAKE_SOURCE_DIR}/src/cepoll/include)

set_target_properties(gpu_demo_gpu_client PROPERTIES
    CUDA_STANDARD 17
    CUDA_STANDARD_REQUIRED ON
)

set_target_properties(gpu_demo_requesting_client PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
)
