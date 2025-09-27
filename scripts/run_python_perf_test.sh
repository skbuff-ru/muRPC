#!/bin/bash
# SPDX-License-Identifier: MIT
# SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
#
# Script to run the Python performance test for muRPC
# This script starts the server, runs the Python performance test, and then stops the server

set -e  # Exit on any error

echo "Starting muRPC server for Python performance test..."

# Start the server in the background
SERVER_CONFIG="temp_server_config.json"
echo '{"host": "127.0.0.1", "port": 18084}' > "$SERVER_CONFIG"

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

# Run the Python performance test
echo "Running Python performance test..."
# The script is executed from build/tests, and we need to access the Python files
# which are in the source directory at /path/to/source/python
# So from build/tests, we need to go to the source root and then to python directory
cd ../../python

# Run the Python performance test with default parameters (small test for CI)
python3 perf_test.py --connections 10 --requests 50 --port 18084

TEST_RESULT=$?

# Go back to the original directory to kill the server
cd ../tests

# Kill the server
echo "Stopping server..."
kill $SERVER_PID

if [ $TEST_RESULT -eq 0 ]; then
    echo "Python performance test PASSED"
    exit 0
else
    echo "Python performance test FAILED"
    exit 1
fi