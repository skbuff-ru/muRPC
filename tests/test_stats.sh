#!/bin/bash
# SPDX-License-Identifier: MIT
# SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
if [ -f test_stats.sh ]; then
    # Direct run
    BUILD_DIR="${SCRIPT_DIR}/../build"
else
    # Possible run from script
    BUILD_DIR=".."
fi

SERVER_BIN="${BUILD_DIR}/examples/muRPC-server"
PERF_CLIENT_BIN="${BUILD_DIR}/tests/perf_test"
BUSCTL_BIN="${BUILD_DIR}/tools/mu_busctl"

PORT=8091
PID_FILE="/tmp/murpc_test_server.pid"

# Create a temporary file for server configuration
SERVER_CONFIG=$(mktemp)

# === Cleanup ===
cleanup() {
    if [[ -f "$PID_FILE" ]]; then
        PID=$(cat "$PID_FILE")
        if kill -0 "$PID" 2>/dev/null; then
            kill "$PID"
            wait "$PID" 2>/dev/null || true
        fi
        rm -f "$PID_FILE"
    fi
    # Clean up the temporary configuration file
    rm -f "$SERVER_CONFIG"
}
trap cleanup EXIT

# === Требуется jq ===
if ! command -v jq &> /dev/null; then
    echo "ERROR: 'jq' is required but not installed. Please install it."
    exit 1
fi

# === Конфиг сервера с включённой статистикой ===
cat > "$SERVER_CONFIG" <<EOF
{
  "port": $PORT,
  "host": "127.0.0.1",
  "enable_stats": true,
  "thread_count": 20
}
EOF

# === Запуск сервера ===
"$SERVER_BIN" --config "$SERVER_CONFIG" --pidfile "$PID_FILE" &
SERVER_PID=$!
sleep 1

if ! kill -0 "$SERVER_PID" 2>/dev/null; then
    echo "ERROR: Server failed to start"
    exit 1
fi

# === Запуск perf_test с 10 подключениями ===
echo "Running perf_test with 10 connections..."
PERF_OUTPUT=$("$PERF_CLIENT_BIN" \
    --host 127.0.0.1 \
    --port "$PORT" \
    --connections 10 \
    --requests 2 \
    --payload-size 1300 \
    2>&1)
PERF_EXIT_CODE=$?

echo "$PERF_OUTPUT"

# === Проверка вывода perf_test ===
if ! echo "$PERF_OUTPUT" | grep -q "Requests per second (RPS):"; then
    echo "ERROR: RPS line missing"
    exit 1
fi
if ! echo "$PERF_OUTPUT" | grep -q "Mbps"; then
    echo "ERROR: Throughput line missing"
    exit 1
fi

# === Запрос статистики ===
echo "Querying server stats via mu_busctl..."
STATS_OUTPUT=$("$BUSCTL_BIN" --port "$PORT" call get_server_stats "[]" 2>&1 | grep '^{')
echo Server stats response:
echo "$STATS_OUTPUT" | jq .

# === Извлечение значений ===
CURRENT_CONN=$(echo "$STATS_OUTPUT" | jq -r '.result.current_connections // empty')
TOTAL_CONN=$(echo "$STATS_OUTPUT" | jq -r '.result.total_connected // empty')
TOTAL_DISC=$(echo "$STATS_OUTPUT" | jq -r '.result.total_disconnected // empty')
rx_resp_count=$(echo "$STATS_OUTPUT" | jq -r ".result.client_stats._unregistered_client_.rx_responses_count // empty")
tx_reqs_count=$(echo "$STATS_OUTPUT" | jq -r ".result.client_stats._unregistered_client_.tx_requests_count // empty")

# === Проверка, что поля существуют ===
if [[ -z "$CURRENT_CONN" || -z "$TOTAL_CONN" || -z "$TOTAL_DISC" ||
      -z "$tx_reqs_count" || -z "$rx_resp_count" ]]; then
    echo "ERROR: Missing stats fields in response"
    exit 1
fi

# === Строгая проверка ожидаемых значений ===
if [[ "$CURRENT_CONN" -eq 1 && "$TOTAL_CONN" -eq 12 && "$TOTAL_DISC" -eq 11 && "$rx_resp_count" -eq 30 && "$tx_reqs_count" -eq 30 ]]; then
    echo "Stats validation PASSED: values match expected counts."
else
    echo "ERROR: Stats mismatch!"
    echo "  current_connections: expected 1, got $CURRENT_CONN"
    echo "  total_connected:     expected 12, got $TOTAL_CONN"
    echo "  total_disconnected:  expected 11, got $TOTAL_DISC"
    echo "  rx_responses_count:  expected 30, got $rx_resp_count"
    echo "  tx_requests_count:   expected 30, got $tx_reqs_count"
    exit 1
fi

# === Проверка кода возврата perf_test ===
if [[ $PERF_EXIT_CODE -ne 0 ]]; then
    echo "ERROR: perf_test failed"
    exit $PERF_EXIT_CODE
fi

echo "[test_stats.sh] PASSED: Performance test and stats validation passed."
exit 0
