# muRPC Python Client

This is a Python implementation of the muRPC client that can communicate with the C++ muRPC server using JSON-RPC 2.0 protocol.

## Features

- Synchronous and asynchronous method calls
- Client and method registration
- Notification subscription and publishing
- Connection management with keepalive
- Timeout handling for RPC calls
- Thread-safe implementation

## Installation

No installation required - just make sure you have Python 3.6+ and the standard library modules used.

## Usage

### Basic Usage

```python
from murpc_client import MuRPCClient

# Configuration
config = {
    "host": "127.0.0.1",
    "port": 8080,
    "client_id": "my_python_client",
    "call_timeout_ms": 10000,
    "keepalive_interval_ms": 2000
}

# Create client
client = MuRPCClient(config)

# Synchronous call
response = client.call_sync("method_name", {"param": "value"})
print(response)

# Asynchronous call
def callback(response):
    print(f"Received response: {response}")

client.call("method_name", {"param": "value"}, callback)

# Register a method that other clients can call
def my_method_handler(params):
    return {"result": "processed", "input": params}

client.register_method("my_method", my_method_handler)

# Send a notification
client.notify("event_name", {"data": "notification payload"})

# Subscribe to notifications
def notification_handler(params):
    print(f"Received notification: {params}")

client.subscribe_notification("event_name", notification_handler)

# Close the client when done
client.close()
```

### Context Manager Usage

```python
from murpc_client import MuRPCClient

config = {
    "host": "127.0.0.1",
    "port": 8080,
    "client_id": "my_client"
}

with MuRPCClient(config) as client:
    response = client.call_sync("echo", {"message": "Hello"})
    print(response)
# Client is automatically closed when exiting the context
```

## API Reference

### `MuRPCClient(config, connection_lost_handler=None)`

Creates a new muRPC client instance.

- `config`: Dictionary or JSON string with configuration options:
  - `host`: Server host (default: "127.0.0.1")
  - `port`: Server port (default: 8080)
  - `client_id`: Optional client identifier
  - `call_timeout_ms`: Call timeout in milliseconds (default: 30000)
  - `keepalive_interval_ms`: Keepalive interval in ms (default: 2000)
  - `message_delimiter`: Message delimiter (default: "⛔")
- `connection_lost_handler`: Optional callback for connection loss

### `call(method, params, callback)`

Asynchronously call a method on the server.

- `method`: Method name to call
- `params`: Parameters to pass to the method
- `callback`: Callback function to handle the response

### `call_sync(method, params=None)`

Synchronously call a method on the server.

- `method`: Method name to call
- `params`: Parameters to pass to the method (default: [])
- Returns: Response dictionary from the server

### `register_client(client_id)`

Register this client with the server.

- `client_id`: Unique identifier for this client
- Returns: Registration response from the server

### `register_method(method, handler)`

Register a method that can be called by other clients.

- `method`: Method name to register
- `handler`: Function to handle method calls
- Returns: Registration response from the server

### `notify(method, params=None)`

Send a notification to the server (fire-and-forget).

- `method`: Method name for the notification
- `params`: Parameters to send with the notification (default: {})

### `subscribe_notification(event, callback)`

Subscribe to notifications from the server.

- `event`: Event name to subscribe to
- `callback`: Function to handle notifications
- Returns: Subscription response from the server

### `unsubscribe_notification(event)`

Unsubscribe from notifications.

- `event`: Event name to unsubscribe from
- Returns: Unsubscription response from the server

### `close()`

Close the client connection and clean up resources.

### `create_client(config_json, connection_lost_handler=None)`

Create a muRPC client from a JSON configuration string.

- `config_json`: JSON string with client configuration
- `connection_lost_handler`: Optional callback for connection loss
- Returns: MuRPCClient instance

## Testing

To test the Python client, make sure the C++ server is running:

```bash
# Build and run the server
mkdir build && cd build
cmake ..
make
./examples/muRPC_server --config ../examples/server.json
```

Then run the test script:

```bash
cd python
python test_client.py
```

## Examples

See `example_client.py` for a complete usage example.