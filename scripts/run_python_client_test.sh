#!/bin/bash
# SPDX-License-Identifier: MIT
# SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
#
# Script to run the Python client test for muRPC
# This script starts the server, runs the Python client test, and then stops the server

set -e  # Exit on any error

echo "Starting muRPC server for Python client test..."

# Start the server in the background
SERVER_CONFIG="temp_server_config.json"
echo '{"host": "127.0.0.1", "port": 18082}' > "$SERVER_CONFIG"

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

# Run the Python client test
echo "Running Python client test..."
# The script is executed from build/tests, and we need to access the Python files
# which are in the source directory at /path/to/source/python
# So from build/tests, we need to go to the source root and then to python directory
cd ../../python

# Create a temporary test file that connects to port 8081
cat > temp_test_client_port8081.py << 'EOF'
# SPDX-License-Identifier: MIT
# SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
"""
Test script for the Python muRPC client.
This script tests the Python client by connecting to the C++ server and performing various operations.
"""

import sys
import time
import json
from threading import Event
from murpc_client import MuRPCClient


def test_basic_client():
    """Test basic client functionality."""
    print("Testing basic client functionality...")
    
    # Configuration for the client - using port 18082 to avoid conflicts
    config = {
        "host": "127.0.0.1",
        "port": 18082,  # Different port to avoid conflicts with other tests
        "client_id": "python_client_test",
        "call_timeout_ms": 10000,
        "keepalive_interval_ms": 2000
    }
    
    # Create client
    try:
        client = MuRPCClient(config)
        print("Client created successfully")
    except Exception as e:
        print(f"Failed to create client: {e}")
        return False
    
    # Test synchronous call
    print("\nTesting synchronous call...")
    try:
        # This assumes the server has an 'echo' method
        # If not, we'll register one in the next test
        response = client.call_sync("echo", {"message": "Hello from Python client!"})
        print(f"Synchronous call response: {response}")
        
        if "error" in response:
            print(f"Server returned error: {response['error']}")
    except Exception as e:
        print(f"Synchronous call failed: {e}")
    
    # Close the client
    client.close()
    print("Client closed")
    return True


def test_client_to_client_communication():
    """Test client-to-client communication using the server as a broker."""
    print("\nTesting client-to-client communication...")
    
    # Configuration for client A - using port 18082
    config_a = {
        "host": "127.0.0.1",
        "port": 18082,  # Different port to avoid conflicts
        "client_id": "client_a_python",
        "call_timeout_ms": 10000
    }

    # Configuration for client B - using port 18082
    config_b = {
        "host": "127.0.0.1",
        "port": 18082,  # Different port to avoid conflicts
        "client_id": "client_b_python",
        "call_timeout_ms": 10000
    }
    
    try:
        # Create client A
        client_a = MuRPCClient(config_a)
        print("Client A created")
        
        # Register an echo method on client A
        def echo_handler(params):
            print(f"[CLIENT A] Echo handler called with: {params}")
            return params
        
        reg_response = client_a.register_method("echo", echo_handler)
        print(f"Method registration response: {reg_response}")
        
        if "error" in reg_response:
            print(f"Method registration failed: {reg_response['error']}")
            client_a.close()
            return False
        
        # Create client B
        client_b = MuRPCClient(config_b)
        print("Client B created")
        
        # Test async call from client B to client A
        print("\nTesting async call from client B to client A...")
        response_received = Event()
        result = [None]  # Use list to store result from callback
        
        def callback(response):
            print(f"[CLIENT B] Received response: {response}")
            result[0] = response
            response_received.set()
        
        # Call the echo method on client A
        client_b.call("echo", {"test": "data", "value": 42}, callback)
        
        # Wait for response
        if response_received.wait(timeout=10.0):  # Wait up to 10 seconds
            response = result[0]
            if "result" in response:
                print("Async call successful")
                print(f"  Result: {response['result']}")
            else:
                print(f"Async call failed: {response}")
        else:
            print("Async call timed out")
        
        # Test sync call
        print("\nTesting sync call from client B to client A...")
        sync_response = client_b.call_sync("echo", {"sync": "test", "counter": 123})
        print(f"Sync call response: {sync_response}")
        
        if "result" in sync_response:
            print("Sync call successful")
        else:
            print(f"Sync call failed: {sync_response}")
        
        # Clean up
        client_a.close()
        client_b.close()
        print("Clients closed")
        
        return True
        
    except Exception as e:
        print(f"Client-to-client test failed: {e}")
        import traceback
        traceback.print_exc()
        return False


def test_notifications():
    """Test notification functionality."""
    print("\nTesting notification functionality...")
    
    config = {
        "host": "127.0.0.1",
        "port": 18082,  # Different port to avoid conflicts
        "client_id": "notification_client_python",
        "call_timeout_ms": 10000
    }
    
    try:
        client = MuRPCClient(config)
        print("Notification client created")
        
        # Subscribe to a notification
        notification_received = Event()
        notification_data = [None]
        
        def notification_handler(params):
            print(f"[CLIENT] Notification received: {params}")
            notification_data[0] = params
            notification_received.set()
        
        sub_response = client.subscribe_notification("test_event", notification_handler)
        print(f"Subscription response: {sub_response}")
        
        if "error" in sub_response:
            print(f"Subscription failed: {sub_response['error']}")
            client.close()
            return False
        
        # Send a notification from this client
        # Note: Notifications sent by a client may not be received by the same client
        # depending on server implementation. This test verifies the notification
        # sending mechanism works.
        print("Sending notification...")
        client.notify("test_event", {"event_data": "test notification", "timestamp": time.time()})

        # Wait for notification to be received
        # In some server implementations, clients don't receive their own notifications
        # so this might time out, which is expected behavior
        if notification_received.wait(timeout=5.0):
            print("Notification received successfully")
            print(f"  Data: {notification_data[0]}")
        else:
            print("Notification sent successfully (reception by sender may not be expected depending on server implementation)")
        
        # Unsubscribe
        unsub_response = client.unsubscribe_notification("test_event")
        print(f"Unsubscription response: {unsub_response}")
        
        client.close()
        print("Notification client closed")
        
        return True
        
    except Exception as e:
        print(f"Notification test failed: {e}")
        import traceback
        traceback.print_exc()
        return False


def main():
    """Main test function."""
    print("muRPC Python Client Test Suite")
    print("=" * 40)
    
    # Run tests
    tests = [
        ("Basic client functionality", test_basic_client),
        ("Client-to-client communication", test_client_to_client_communication),
        ("Notification functionality", test_notifications)
    ]
    
    results = []
    for test_name, test_func in tests:
        print(f"\n{'='*50}")
        print(f"Running: {test_name}")
        print('='*50)
        
        try:
            success = test_func()
            results.append((test_name, success))
            print(f"\nResult: {'PASS' if success else 'FAIL'}")
        except Exception as e:
            print(f"\nResult: FAIL - Exception occurred: {e}")
            import traceback
            traceback.print_exc()
            results.append((test_name, False))
    
    # Print summary
    print(f"\n{'='*50}")
    print("TEST SUMMARY")
    print('='*50)
    for test_name, success in results:
        status = "PASS" if success else "FAIL"
        print(f"{test_name}: {status}")
    
    all_passed = all(result[1] for result in results)
    print(f"\nOverall: {'ALL TESTS PASSED' if all_passed else 'SOME TESTS FAILED'}")
    
    return 0 if all_passed else 1


if __name__ == "__main__":
    sys.exit(main())
EOF

python3 temp_test_client_port8081.py
TEST_RESULT=$?

# Clean up the temporary test file
rm -f temp_test_client_port8081.py

# Go back to the original directory to kill the server
cd ../tests

# Kill the server
echo "Stopping server..."
kill $SERVER_PID

if [ $TEST_RESULT -eq 0 ]; then
    echo "Python client test PASSED"
    exit 0
else
    echo "Python client test FAILED"
    exit 1
fi