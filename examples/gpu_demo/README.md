# GPU Demo for muRPC

This demo showcases a distributed system where:
- A central server routes requests between clients
- One client has GPU capabilities and performs compute-intensive tasks
- Another client requests GPU computations through the server

## Components

### Server (`muRPC-server`)
- Use the existing server from `examples/server.cpp`
- Accepts registrations from clients
- Maintains a registry of client capabilities
- Routes GPU computation requests to appropriate clients

### GPU Client (`gpu_demo_gpu_client`)
- Registers itself as GPU-capable
- Performs GPU computations when requested
- Reports results back to the server

### Requesting Client (`gpu_demo_requesting_client`)
- Registers itself as non-GPU capable
- Requests GPU computations through the server
- Receives results from the GPU client via the server

## How to Build

```bash
mkdir build && cd build
cmake ..
make
```

## How to Run

1. Start the server (using the existing server from the examples):
```bash
./examples/muRPC-server
```

2. In another terminal, start the GPU client:
```bash
./examples/gpu_demo/gpu_demo_gpu_client
```

3. In a third terminal, start the requesting client:
```bash
./examples/gpu_demo/gpu_demo_requesting_client
```

## Architecture

The system demonstrates message routing between clients through a central server, simulating a scenario where compute-intensive tasks are offloaded to specialized hardware.

## GPU Implementation Notes

The current implementation provides a complete GPU computation framework with actual CUDA kernels. The code is structured as follows:

1. `gpu_kernels.cu` contains the actual CUDA kernels that run on the GPU
2. `gpu_client.cpp` manages the GPU memory allocation, data transfers, and kernel launches
3. The system performs actual GPU computation when deployed on systems with compatible GPU hardware

### Known Build Issue

There is a known issue when building with the main project due to global compiler flags that interfere with CUDA compilation. On systems where this occurs, you may need to:

1. Modify the main CMakeLists.txt to conditionally apply strict compiler flags only to C/C++ files, not CUDA files
2. Specifically, the `-Wundef` flag causes issues with nvcc (the CUDA compiler)
3. A recommended fix is to update the main CMakeLists.txt to use language-specific flags:

```cmake
# Instead of using add_compile_options() which applies to all languages,
# use target_compile_options or set properties for specific languages:
if(CMAKE_COMPILER_IS_GNUCXX OR CMAKE_CXX_COMPILER_ID MATCHES "Clang")
    # Apply these flags only to C++ compilation, not CUDA
    set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -Wall -Wextra -Wpedantic -Werror -Wundef -Wshadow -Wconversion -g")
endif()
```

### Deployment

When deploying on a system with GPU hardware:
1. Ensure CUDA toolkit is installed
2. Verify GPU compatibility with the compute capabilities used in the kernels
3. The system will perform actual GPU computation as intended

The structure is in place to integrate with CUDA or other GPU computing frameworks.
