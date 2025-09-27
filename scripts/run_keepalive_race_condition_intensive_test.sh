#!/bin/bash
# SPDX-License-Identifier: MIT
# SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru

# Script to run keepalive race condition intensive test with external server
# This script is expected to run from the build directory where executables are located
set -e

TEST_PORT=8098

# Kill any existing server processes on the same port first
echo "Killing any existing server processes on port $TEST_PORT..."
pkill -f "muRPC-server" 2>/dev/null || true
sleep 1

# Start server in background with config from examples/server_keepalive_test.json
echo "Starting server on port $TEST_PORT with keepalive test config..."

# The script is run from build/tests directory during CTest execution
# The executable is at ../examples/muRPC-server-test from that location (compiled with echo method enabled)
SERVER_PATH="../examples/muRPC-server-test"
CONFIG_PATH="../../examples/server_keepalive_test.json"

"$SERVER_PATH" --config "$CONFIG_PATH" &
SERVER_PID=$!

# Give the server time to start
echo "Waiting for server to start..."
sleep 3

# Check if server is running
if kill -0 $SERVER_PID 2>/dev/null; then
    echo "Server is running with PID $SERVER_PID"
else
    echo "Failed to start server"
    exit 1
fi

# Run the keepalive race condition intensive test
echo "Running keepalive race condition intensive test"
timeout 120s ./keepalive_race_condition_intensive_test

TEST_RESULT=$?

# Kill the server
echo "Stopping server..."
kill $SERVER_PID 2>/dev/null || true

if [ $TEST_RESULT -eq 0 ]; then
    echo "Keepalive race condition intensive test PASSED"
    exit 0
else
    echo "Keepalive race condition intensive test FAILED (exit code: $TEST_RESULT)"
    exit 1
fi