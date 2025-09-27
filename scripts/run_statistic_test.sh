#!/bin/bash
# SPDX-License-Identifier: MIT
# SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru

# Script to run statistic test with server
# This script is expected to run from the build directory where executables are located
set -e

# Kill any existing server processes on the same port first
echo "Killing any existing server processes..."
pkill -f "muRPC-server" 2>/dev/null || true
sleep 1

# Start server in background with config from examples/server.json (now performance-optimized)
echo "Starting server with config from examples/server.json..."
# The script is run from build/tests directory, where CTest executes it
# The executable is at ../examples/muRPC-server from that location
SERVER_PATH="../examples/muRPC-server"
# The config file is in the source examples directory, accessible from where this script is located
# We get the directory of this script first, then go up to project root, then to examples
SCRIPT_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" && pwd )"
# SCRIPT_DIR is now /path/to/project/scripts
PROJECT_ROOT="$(dirname "$SCRIPT_DIR")"
CONFIG_PATH="$PROJECT_ROOT/examples/server.json"
timeout 5s "$SERVER_PATH" --config "$CONFIG_PATH" &
SERVER_PID=$!

# Give the server time to start
sleep 3

# Run the statistic test
echo "Running statistic test"
timeout 5s ./statistic_test

TEST_RESULT=$?

# Kill the server
echo "Stopping server..."
kill $SERVER_PID 2>/dev/null || true

if [ $TEST_RESULT -eq 0 ]; then
    echo "Statistic test PASSED"
    exit 0
else
    echo "Statistic test FAILED"
    exit 1
fi
