# Cepoll Library

A high-performance C library for reading data from sockets using epoll with nginx-like event loop and CPU scaling capabilities.

## Features

- **Epoll-based**: Uses Linux epoll for efficient I/O multiplexing
- **Nginx-like event loop**: Implements a master-worker architecture for scalability
- **Delimiter-based reading**: Provides `ce_read_until` function to read data until a specific delimiter is found
- **CPU scaling**: Supports multiple worker processes to utilize multiple CPU cores
- **Buffer management**: Efficient dynamic buffer allocation and management
- **Callback handlers**: Custom callback functions for processing data when delimiters are found

## API

### Core Functions

- `ce_pool_create(size_t max_connections)` - Create a new event loop pool
- `ce_pool_add_server(ce_pool_t *pool, int port, ce_read_handler_pt handler, void *user_data)` - Add a server socket
- `ce_pool_add_socket(ce_pool_t *pool, int socket_fd, ce_read_handler_pt handler, void *user_data)` - Add an existing socket
- `ce_pool_add_worker_connections(ce_pool_t *pool, int worker_count)` - Add worker processes for scaling
- `ce_pool_run(ce_pool_t *pool)` - Start the event loop
- `ce_pool_destroy(ce_pool_t *pool)` - Clean up and destroy the event loop

### Callback Handler

The library uses callback functions that are called when a delimiter is found:

```c
int my_handler(ce_pool_t *pool, int fd, void *data, size_t len, void *user_data) {
    // Process the data up to the delimiter
    // Return 0 on success, negative value to close connection
    return 0;
}
```

### Delimiter Reading

- `ce_read_until(ce_pool_t *pool, int fd, char *delimiter, int delimiter_size)` - Process buffer looking for delimiter

## Usage Example

```c
#include "cepoll.h"
#include <stdio.h>

int echo_handler(ce_pool_t *pool, int fd, void *data, size_t len, void *user_data) {
    if (len > 0) {
        printf("Received: %.*s\n", (int)len, (char*)data);
        send(fd, data, len, 0);  // Echo back
    }
    return 0;
}

int main() {
    ce_pool_t *pool = ce_pool_create(100);
    ce_pool_add_server(pool, 8080, echo_handler, NULL);
    ce_pool_add_worker_connections(pool, 4);
    ce_pool_run(pool);
    ce_pool_destroy(pool);
    return 0;
}
```

## Building

To compile the library and examples:

```bash
gcc -I./include -o bin/echo_server examples/echo_server.c src/cepoll.c -lpthread
```

## Architecture

The library implements an nginx-like architecture where:

1. A master process accepts new connections
2. Worker processes handle I/O operations using epoll
3. Delimiter-based message processing allows handling of complete messages
4. Dynamic buffer management handles variable-length messages

## License

This project is licensed under the [MIT License](../../../LICENSE) - see the LICENSE file for details.

## Commercial Version

A commercial version with extended features is available. For details, please contact us at info@skbuff.ru

## Client-to-Worker Mapping Feature

This implementation includes enhanced client-to-worker mapping functionality:

- **Client Identification**: Each client connection is identified by its IP address and port combination
- **Consistent Worker Assignment**: Each unique client is consistently mapped to the same worker thread for the duration of the connection
- **Load Distribution**: New clients are distributed among available workers using a round-robin approach (can be enhanced for CPU load-based distribution)
- **Persistent Mapping**: The client-to-worker mapping persists for the entire connection lifetime
- **Connection Cleanup**: Client mappings are properly cleaned up when connections are closed

### Implementation Details

1. When a client connection is accepted, the client's IP and port are stored
2. A mapping is created between the client's address and a specific worker thread
3. Subsequent events for that client's connection are logically associated with the same worker
4. The mapping is removed when the connection is closed

### Important Architecture Note

This implementation maintains the shared epoll architecture where all worker threads share the same epoll instance. While this allows efficient I/O processing, it means that technically any thread can process events for any file descriptor. The client-to-worker mapping functionality provides the foundation for consistent client handling and can be extended to implement more sophisticated routing mechanisms if the architecture is modified in the future.