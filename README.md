# muRPC by skbuff.ru

```
                            ┌──────────────────┐
                            │   muRPC Server   │
                            │   (RPC2.0 bus)   │
                            └─────────┬────────┘
                                      │
           ┌──────────────────────────┼─────────────────────────┐
           │                          │                         │
    ┌──────▼──────┐           ┌──────▼──────┐           ┌──────▼──────┐
    │  Client A   │           │  Client B   │           │  Client C   │
    │(Registers   │           │(Registers   │           │(Calls A's   │
    │ method)     │           │ method)     │           │ method)     │
    └─────────────┘           └─────────────┘           └─────────────┘
           │                          │                          │
           └──────────────────────────┼──────────────────────────┘
                                      │
                    Inter-client communication via muRPC bus server
```

A lightweight C++ Remote Procedure Call (RPC) library that provides JSON-RPC functionality. Enables developers to create client-server applications with simple method calls over the network using JSON as the data interchange format.

## Table of Contents
- [Overview](#overview)
- [Features](#features)
- [Installation](#installation)
- [Usage](#usage)
- [API Documentation](#api-documentation)
- [Configuration](#configuration)
- [Testing](#testing)
- [Performance](#performance)
- [Contributing](#contributing)
- [Known Issues](#known-issues)
- [License](#license)
- [Support](#support)

## Overview

muRPC is a high-performance C++ library that implements the JSON-RPC 2.0 protocol. It's designed for building efficient client-server applications with support for both synchronous and asynchronous communication patterns.

## Features

- **JSON-RPC 2.0 compliant**: Full implementation of the JSON-RPC 2.0 specification
- **Dual APIs**: Both synchronous and asynchronous client call methods
- **Flexible JSON backends**: Supports both nlohmann JSON and RapidJSON as JSON parsing libraries
- **Persistent connections**: Client session support for persistent connections
- **Event notifications**: Support for event-based communication
- **Connection monitoring**: Built-in connection statistics and monitoring
- **Thread-safe**: Proper synchronization for multi-threaded environments
- **High performance**: Optimized for speed and low latency
- **Multi-threaded server**: Built-in support for handling multiple concurrent connections
- **Client-side method registration**: Allows clients to register methods callable by the server
- **Advanced statistics**: Detailed metrics for monitoring server and client behavior
- **Inter-client communication**: Clients can register methods that can be called by other clients through the server
- **Configurable timeouts**: Keepalive, connection, and call timeout options
- **Bus-like architecture**: Clients can register with unique IDs and communicate peer-to-peer via the server

## Installation

### Prerequisites

- C++17 compatible compiler (GCC 7+ or Clang 5+)
- CMake 3.14 or higher
- Threads library (available on most systems)
- Git (for cloning the repository)

### Dependencies

The library has the following dependencies:
- **JSON library**: Either nlohmann_json or RapidJSON (both included in external/)
- **Optional**: tcmalloc for improved memory allocation performance

### Building

```bash
# Clone the repository
git clone <repository-url>
cd muRPC

# Create build directory
mkdir build && cd build

# Configure with CMake (default configuration)
cmake ..

# Or configure with specific options (see Build Options below)
cmake .. -DMURPC_JSON_BACKEND=rapidjson -DMURPC_ENABLE_LOGGING=ON -DCMAKE_BUILD_TYPE=Release

# Build the project (using all available cores)
make -j$(nproc)

# Run tests
ctest

# Or run tests with verbose output
ctest --verbose
```
## Usage

### Server Example

Here's a basic server example with method registration and configuration:

```cpp
#include <muRPC/server.hpp>
#include <iostream>
#include <thread>
#include <chrono>

int main() {
    // Create server configuration
    muRPC::Json config = muRPC::Json::object();
    config.set("port", 8080);
    config.set("host", "0.0.0.0");
    config.set("keepalive_timeout_ms", 5000);
    config.set("thread_count", 4); // Multi-threaded server with 4 worker threads

    // Create server instance
    muRPC::Server server(config.dump());

    // Register a simple 'add' method
    server.register_method("add", [](const muRPC::Json& request) {
        const auto& params = request["params"];

        // Handle both array and object parameter formats
        double a, b;
        if (params.is_array()) {
            a = params[0].get_number();
            b = params[1].get_number();
        } else {
            a = params["a"].get_number();
            b = params["b"].get_number();
        }

        // Create proper JSON-RPC 2.0 response
        muRPC::Json result = muRPC::Json::object();
        result.set("jsonrpc", "2.0");
        result.set("result", a + b);
        result.set("id", request["id"]); // Echo back the request ID
        return result;
    });

    // Register a method that returns server statistics
    server.register_method("get_server_stats", [&](const muRPC::Json& request) {
        // NOTE: This would require including stats.hpp or using available API
        muRPC::Json result = muRPC::Json::object();
        result.set("jsonrpc", "2.0");
        result.set("result", muRPC::Json::object()); // Placeholder stats
        result.set("id", request["id"]);
        return result;
    });

    std::cout << "Server running on port 8080..." << std::endl;

    // Keep the server running - in real applications, use signal handlers
    // for graceful shutdown as shown in the examples/server.cpp
    while(true) {
        std::this_thread::sleep_for(std::chrono::seconds(1));
    }

    return 0;
}
```

### Client Example

Here's how to create a client that connects to the server:

```cpp
#include <muRPC/client.hpp>
#include <iostream>
#include <thread>
#include <chrono>

int main() {
    // Create client configuration
    muRPC::Json config = muRPC::Json::object();
    config.set("host", "127.0.0.1");
    config.set("port", 8080);
    config.set("keepalive_interval_ms", 2000); // Keep connection alive
    config.set("call_timeout_ms", 30000);      // 30 second timeout for calls

    // Create client instance
    muRPC::Client client(config.dump());

    // Register this client with an ID (optional, for bus-like communication)
    auto reg_response = client.register_client("my_client_id");
    if (reg_response.contains("error")) {
        std::cout << "Client registration failed: " << reg_response["error"].dump() << std::endl;
    }

    // Synchronous call example
    muRPC::Json params = muRPC::Json::array();
    params.set(0, 10);
    params.set(1, 20);

    muRPC::Json result = client.call_sync("add", params);
    if (result.contains("result")) {
        std::cout << "Sync result: " << result["result"].get_number() << std::endl;
    } else if (result.contains("error")) {
        std::cout << "Sync error: " << result["error"].dump() << std::endl;
    }

    // Asynchronous call example
    client.call("add", params, [](muRPC::Json response) {
        if (response.contains("result")) {
            std::cout << "Async result: " << response["result"].get_number() << std::endl;
        } else if (response.contains("error")) {
            std::cout << "Async error: " << response["error"].dump() << std::endl;
        }
    });

    // Example of registering a method that can be called by the server
    auto method_reg_result = client.register_method("client_method", [](const muRPC::Json& params) {
        std::cout << "Server called client method with params: " << params.dump() << std::endl;
        muRPC::Json response = muRPC::Json::object();
        response.set("jsonrpc", "2.0");
        response.set("result", "client response");
        // Note: id is typically handled by the library layer
        return params; // Return original params as result (or handle as needed)
    });

    // Keep the client running to handle async responses and server-initiated calls
    std::this_thread::sleep_for(std::chrono::seconds(5));

    return 0;
}
```

### Inter-Client Communication Example

One of the powerful features of muRPC is that clients can register methods that can be called by other clients through the server:

```cpp
#include <muRPC/client.hpp>
#include <iostream>
#include <future>
#include <thread>

int main() {
    // Client A configuration
    muRPC::Json config_a = muRPC::Json::object();
    config_a.set("host", "127.0.0.1");
    config_a.set("port", 8080);

    muRPC::Client client_a(config_a.dump());

    // Register client A with an ID
    client_a.register_client("client_a");

    // Register an 'echo' method that other clients can call
    client_a.register_method("echo", [](const muRPC::Json& params) {
        std::cout << "[CLIENT A] Echo method called with: " << params.dump() << std::endl;
        return params; // Echo back the params
    });

    // Client B configuration
    muRPC::Json config_b = muRPC::Json::object();
    config_b.set("host", "127.0.0.1");
    config_b.set("port", 8080);

    muRPC::Client client_b(config_b.dump());

    // Register client B with an ID
    client_b.register_client("client_b");

    // Call the echo method on client A from client B
    muRPC::Json params = muRPC::Json::array();
    params.set(0, "Hello from client B!");
    params.set(1, 42);

    // Use a future to wait for the async response
    std::promise<muRPC::Json> result_promise;
    auto result_future = result_promise.get_future();

    client_b.call("echo", params, [&result_promise](muRPC::Json response) {
        result_promise.set_value(std::move(response));
    });

    // Wait for response
    if (result_future.wait_for(std::chrono::seconds(5)) == std::future_status::ready) {
        muRPC::Json response = result_future.get();
        if (response.contains("result")) {
            std::cout << "Client B received result: " << response["result"].dump() << std::endl;
        }
    }

    return 0;
}
```

## API Documentation

### Server API

The server API provides functionality for creating RPC servers and registering methods to handle incoming requests.

#### Server Class

```cpp
class Server {
public:
    explicit Server(const std::string& config_json);
    explicit Server(const muRPC::Json& config);
    ~Server();
    
    void register_method(const std::string& name, MethodHandler handler);
    void stop();
    
    Stats get_stats() const;
};
```

- `Server(const std::string& config_json)`: Creates a server with configuration in JSON string format
- `register_method(...)`: Registers a method handler that will process incoming RPC requests
- `stop()`: Stops the server
- `get_stats()`: Returns connection statistics

#### Method Handler

```cpp
using MethodHandler = std::function<Json(const Json& request)>;
```

Method handlers receive the full JSON-RPC request and should return a properly formatted JSON-RPC response.

### Client API

The client API provides functionality for making RPC calls to a server.

#### Client Class

```cpp
class Client {
public:
    explicit Client(const std::string& config_json,
                    std::function<void()> connection_lost_handler = {});
    explicit Client(const muRPC::Json& config,
                    std::function<void()> connection_lost_handler = {});
    ~Client();

    // Asynchronous call - the main API
    void call(const std::string& method, const Json& params, std::function<void(Json)> callback);

    // Synchronous versions
    Json call_sync(const std::string& method, const Json& params = Json::array());

    // Client-side method registration
    Json register_client(const std::string& client_id);
    Json register_method(const std::string& method, MethodHandler handler);
    
    // Notifications
    void notify(const std::string& method, const Json& params = Json::array());
    
    // Subscription to notifications
    Json subscribe_notification(const std::string& event, std::function<void(const Json& params)> callback);
    Json unsubscribe_notification(const std::string& event);
};
```

- `call(...)`: Makes an asynchronous RPC call with a callback for the response
- `call_sync(...)`: Makes a synchronous RPC call that blocks until a response is received
- `register_client(...)`: Registers the client with a unique ID for bus-like communication
- `register_method(...)`: Registers methods that can be called by the server or other clients
- `notify(...)`: Sends a notification to the server (no response expected)
- `subscribe_notification(...)`: Subscribes to server-sent notifications
- `unsubscribe_notification(...)`: Unsubscribes from server-sent notifications

### JSON Handling

muRPC uses its own JSON implementation that can interface with both nlohmann JSON and RapidJSON backends depending on the build configuration. The API provides methods for:
- Creating JSON objects and arrays: `Json::object()`, `Json::array()`
- Setting values: `obj.set("key", value)`
- Getting values: `obj["key"].get_number()`, `obj["key"].get_string()`, etc.
- Checking types: `obj.is_array()`, `obj.is_object()`, etc.
- Parsing from string: `muRPC::parse_json(json_string)`
- Serializing to string: `muRPC::serialize_json(obj)` or `obj.dump()`


## Testing

The project includes comprehensive tests covering various aspects:

### Test Types

- **Interoperability tests**: Verify client-server communication
- **Performance tests**: Benchmark throughput and latency
- **Unit tests**: Test individual components
- **Stress tests**: Test under high load and edge conditions
- **Keepalive tests**: Verify connection management
- **Rate limiting tests**: Validate rate limiting functionality
- **Reconnection tests**: Test reconnection behavior

### Running Tests

```bash
# Run all tests
ctest

# Run all tests with verbose output
ctest --verbose

# Run specific test
./tests/client_interop_test

# Run all builds and tests (including different configurations)
./build_all.sh
```

### Test Configuration

The `build_all.sh` script runs tests for multiple configurations:
- Both JSON backends: nlohmann and rapidjson
- Both logging modes: enabled and disabled

## Configuration

### Server Configuration

The server accepts a JSON configuration object with the following parameters:

```json
{
  "host": "0.0.0.0",
  "port": 8080,
  "keepalive_timeout_ms": 5000,
  "max_connections": 100
}
```

### Client Configuration

The client accepts a JSON configuration object with the following parameters:

```json
{
  "host": "127.0.0.1",
  "port": 8080,
  "keepalive_timeout_ms": 5000,
  "reconnect_interval_ms": 1000
}
```

## Performance

The library is optimized for high-performance scenarios:

- Uses epoll-based I/O multiplexing for efficient connection handling
- Zero-copy JSON parsing where possible
- Thread-pool for handling requests
- Optional tcmalloc integration for improved memory allocation performance

## Contributing

We welcome contributions to the muRPC project! To contribute:

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Add tests if applicable
5. Ensure all tests pass
6. Submit a pull request

## Known Issues

- **Connection handling under high load**: Under extremely high load, connection management might require fine-tuning of timeout parameters.
- **Memory usage with many concurrent clients**: When handling a very large number of concurrent clients, memory usage may increase significantly. Consider using tcmalloc for better memory allocation performance.

## Contributing

We welcome contributions to the muRPC project! To contribute:

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Add tests if applicable
5. Ensure all tests pass
6. Submit a pull request

## License

This project is licensed under the [MIT License](LICENSE) - see the LICENSE file for details.

## Commercial Version

A commercial version with extended features is available. For details, please contact us at info@skbuff.ru

## Support

For support, please open an issue in the GitHub repository. For urgent or commercial support, please contact the maintainers.
