#!/bin/bash
# SPDX-License-Identifier: MIT
# SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
#
# Script to run the Python example client for muRPC
# This script starts the server, runs the Python example client, and then stops the server

set -e  # Exit on any error

echo "Starting muRPC server for Python example client..."

# Start the server in the background
SERVER_CONFIG="temp_server_config.json"
echo '{"host": "127.0.0.1", "port": 18083}' > "$SERVER_CONFIG"

# Start the server in the background and capture its PID
../examples/muRPC-server --config "$SERVER_CONFIG" &
SERVER_PID=$!

# Wait a moment for the server to start
sleep 2

# Check if the server is running
if kill -0 $SERVER_PID 2>/dev/null; then
    echo "Server started successfully with PID $SERVER_PID"
else
    echo "Failed to start server"
    exit 1
fi

# Run the Python example client
echo "Running Python example client..."
# The script is executed from build/tests, and we need to access the Python files
# which are in the source directory at /path/to/source/python
# So from build/tests, we need to go to the source root and then to python directory
cd ../../python

# Create a temporary example client that connects to port 18083
cat > temp_example_client_port18083.py << 'EOF'
# SPDX-License-Identifier: MIT
# SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
"""
Example usage of the muRPC Python client.
This demonstrates how to use the Python client to communicate with the muRPC server.
Modified to use a different port for testing purposes.
"""

import time
from murpc_client import MuRPCClient


def main():
    print("muRPC Python Client Example")
    print("=" * 30)

    # Configuration for the client - using port 18083 to avoid conflicts
    config = {
        "host": "127.0.0.1",
        "port": 18083,  # Different port to avoid conflicts with other tests
        "client_id": "python_example_client_test",
        "call_timeout_ms": 10000,
        "keepalive_interval_ms": 2000
    }

    # Create client
    client = MuRPCClient(config)
    print("Python client created and connected to server")

    # Example 1: Register a method that other clients can call
    def hello_handler(params):
        name = params.get("name", "World")
        return {"message": f"Hello, {name}!", "timestamp": time.time()}

    reg_response = client.register_method("hello", hello_handler)
    if "result" in reg_response:
        print("Method 'hello' registered successfully")
    else:
        print(f"Method registration failed: {reg_response.get('error')}")

    # Example 2: Make a synchronous call to a server method (if available)
    print("\nMaking a synchronous call...")
    response = client.call_sync("get_server_stats", {})
    print(f"Server stats response: {response}")

    # Example 3: Make an asynchronous call
    print("\nMaking an asynchronous call...")
    def async_callback(response):
        print(f"Async call response: {response}")

    client.call("get_server_stats", {}, async_callback)

    # Wait a bit for async response
    time.sleep(1)

    # Example 4: Send a notification
    print("\nSending a notification...")
    client.notify("client_status", {"status": "active", "client": "python_example"})

    # Example 5: Subscribe to notifications (if server supports event system)
    def notification_handler(params):
        print(f"Received notification: {params}")

    sub_response = client.subscribe_notification("server_events", notification_handler)
    if "result" in sub_response:
        print("Subscribed to 'server_events'")
    else:
        print(f"Subscription failed: {sub_response.get('error', 'Unknown error')}")

    # Keep the client alive for a few seconds to receive potential notifications
    print("\nKeeping client alive for 5 seconds to receive notifications...")
    time.sleep(5)

    # Cleanup
    client.close()
    print("\nPython client example completed")


if __name__ == "__main__":
    main()
EOF

python3 temp_example_client_port18083.py
TEST_RESULT=$?

# Clean up the temporary example file
rm -f temp_example_client_port18083.py

# Go back to the original directory to kill the server
cd ../tests

# Kill the server
echo "Stopping server..."
kill $SERVER_PID

if [ $TEST_RESULT -eq 0 ]; then
    echo "Python example client test PASSED"
    exit 0
else
    echo "Python example client test FAILED"
    exit 1
fi