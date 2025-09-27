# SPDX-License-Identifier: MIT
# SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
"""
Example usage of the muRPC Python client.
This demonstrates how to use the Python client to communicate with the muRPC server.
"""

import time
from murpc_client import MuRPCClient


def main():
    print("muRPC Python Client Example")
    print("=" * 30)
    
    # Configuration for the client
    config = {
        "host": "127.0.0.1",
        "port": 8080,  # Default port for the server
        "client_id": "python_example_client",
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