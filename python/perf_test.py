# SPDX-License-Identifier: MIT
# SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
"""
Python Performance Test Utility for muRPC

This script performs performance testing on a muRPC server similar to the C++ perf_test.
It creates multiple concurrent connections and sends requests to measure performance metrics.
"""

import argparse
import sys
import time
import threading
from threading import Thread, Lock
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Dict, Any, List
import signal
import sys
import json

from murpc_client import MuRPCClient


class TestConfig:
    def __init__(self):
        self.host = "127.0.0.1"
        self.port = 8080
        self.connections = 100
        self.requests_per_conn = 1000
        self.payload_size = 0
        self.validate = False
        self.infinite_mode = False
        self.max_concurrent_per_conn = 10


class ConnectionStats:
    def __init__(self):
        self.total_requests = 0
        self.total_responses = 0
        self.total_bytes_sent = 0
        self.total_bytes_recv = 0
        self.start_time = None
        self.end_time = None
        self.success = True
        self.should_stop = False
        self.last_report_time = None
        self.consecutive_timeouts = 0
        self.lock = Lock()
        self.request_times = []  # Store individual request times for latency analysis


def generate_payload(size: int) -> str:
    """Generate a payload of specified size."""
    return 'x' * size


def run_connection(cfg: TestConfig, conn_id: int, stats: ConnectionStats):
    """Run a single connection performance test."""
    client = None
    connection_failed = False
    
    try:
        # Create config for client
        # For large payloads, we need a longer timeout
        call_timeout_ms = 5000  # 5 seconds default
        if cfg.payload_size > 10000:  # If payload is larger than 10KB
            call_timeout_ms = 30000  # 30 seconds timeout
        elif cfg.payload_size > 5000:  # If payload is larger than 5KB
            call_timeout_ms = 15000  # 15 seconds timeout
        elif cfg.payload_size > 1000:  # If payload is larger than 1KB
            call_timeout_ms = 10000  # 10 seconds timeout

        client_config = {
            "host": cfg.host,
            "port": cfg.port,
            "client_id": f"perf_client_{conn_id}",
            "call_timeout_ms": call_timeout_ms,
            "keepalive_interval_ms": 0  # Disable keepalive for perf test
        }

        # Create client (only one optimized implementation now)
        client = MuRPCClient(client_config)
        
        # Enable statistics on server
        stats_enable_req = {"enable": True}
        resp = client.call_sync("rpcbus.setServerStats", stats_enable_req)
        if "result" not in resp:
            raise RuntimeError(f"Can't enable statistics. Response: {resp.get('error', 'unknown error')}")
        
        # Generate payload once for the entire connection
        payload = generate_payload(cfg.payload_size)
        
        # Wait for start signal
        # In this Python version, we'll start immediately since synchronization
        # is handled differently than in C++
        stats.start_time = time.time()
        stats.last_report_time = stats.start_time
        
        # Process requests sequentially
        for request_counter in range(cfg.requests_per_conn) if not cfg.infinite_mode else iter(int, 1):
            if stats.should_stop:
                break
                
            # Create parameters for current request
            params = {
                "a": float(request_counter),
                "b": float(request_counter + 1),
                "conn_id": conn_id
            }
            if payload:
                params["payload"] = payload
            
            stats.total_requests += 1

            # Measure request time for latency analysis
            start_time = time.time()
            response = client.call_sync("add", params)
            end_time = time.time()

            # Record request time
            stats.request_times.append(end_time - start_time)

            stats.total_responses += 1

            # Calculate approximate bytes sent/received for stats
            req_obj = {
                "jsonrpc": "2.0",
                "method": "add",
                "params": params,
                "id": 777,
                "conn_id": conn_id
            }
            req_json_str = json.dumps(req_obj, separators=(',', ':'))
            req_str = req_json_str + '⛔'  # Default delimiter

            resp_json_str = json.dumps(response, separators=(',', ':'))
            resp_str = resp_json_str + '⛔'  # Default delimiter

            stats.total_bytes_sent += len(req_str)
            stats.total_bytes_recv += len(resp_str)
            
            # Check for errors in response
            if "error" in response:
                stats.success = False
                print(f"[perf_test] conn_id={conn_id} request={request_counter} server error: "
                      f"{response['error'].get('message', 'unknown error')}")
            
            # Check should_stop flag more frequently
            if stats.should_stop:
                break
                
            # Optional validation
            if cfg.validate:
                if "error" in response:
                    stats.success = False
                    break
                if "result" not in response or not isinstance(response["result"], (int, float)):
                    stats.success = False
                    break
                if payload and response.get("payload") != payload:
                    stats.success = False
                    break
            
            # In infinite mode, yield occasionally to prevent overwhelming the server
            if cfg.infinite_mode and request_counter % 100 == 0:
                time.sleep(0.01)  # 10ms
                
                # Check if this connection should stop due to failures
                if stats.should_stop:
                    break
            
            # Check should_stop flag more frequently
            if stats.should_stop:
                break
        
        stats.end_time = time.time()
        
    except Exception as e:
        stats.success = False
        connection_failed = True
        print(f"[perf_test] Connection failed for conn_id={conn_id}, error: {str(e)}")
        stats.should_stop = True
    
    finally:
        if client:
            client.close()
        
        # If connection failed at the start, set start and end times
        if connection_failed and stats.start_time is None:
            stats.start_time = time.time()
            stats.end_time = stats.start_time


def main():
    parser = argparse.ArgumentParser(description="muRPC Performance Test")
    parser.add_argument("--connections", type=int, default=100, help="Number of concurrent connections (default: 100)")
    parser.add_argument("--requests", type=int, default=1000, help="Number of requests per connection (default: 1000, use 0 for infinite)")
    parser.add_argument("--payload-size", type=int, default=0, help="Size of payload in bytes (default: 0)")
    parser.add_argument("--validate", action="store_true", help="Enable response validation (default: disabled)")
    parser.add_argument("--host", default="127.0.0.1", help="Server hostname (default: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=8080, help="Server port number (default: 8080)")
    parser.add_argument("--concurrent", type=int, default=10, help="Max concurrent requests per connection (default: 10)")
    
    args = parser.parse_args()
    
    cfg = TestConfig()
    cfg.host = args.host
    cfg.port = args.port
    cfg.connections = args.connections
    cfg.requests_per_conn = args.requests if args.requests != 0 else 1000  # Default for infinite mode
    cfg.infinite_mode = (args.requests == 0)
    cfg.payload_size = args.payload_size
    cfg.validate = args.validate
    cfg.max_concurrent_per_conn = args.concurrent
    
    print("[perf_test] WARNING: This test requires external server")
    
    if cfg.infinite_mode:
        print("muRPC Performance Test (INFINITE MODE)")
    else:
        print("muRPC Performance Test (using optimized Python MuRPCClient)")

    print(f"   Target: {cfg.host}:{cfg.port}")
    print(f"   Connections: {cfg.connections}")
    print(f"   Requests per connection: {'INFINITE' if cfg.infinite_mode else cfg.requests_per_conn}")
    print(f"   Payload size: {cfg.payload_size} bytes")
    print(f"   Validation: {'enabled' if cfg.validate else 'disabled'}")
    print(f"   Total requests: {'INFINITE' if cfg.infinite_mode else cfg.connections * cfg.requests_per_conn}")
    
    print(f"Checking if server is running at {cfg.host}:{cfg.port}...")
    
    # Test connection to server
    try:
        # For the test connection, also consider payload size for timeout
        test_timeout_ms = 1000  # 1 second default
        if cfg.payload_size > 10000:  # If payload is larger than 10KB
            test_timeout_ms = 5000  # 5 seconds timeout
        elif cfg.payload_size > 5000:  # If payload is larger than 5KB
            test_timeout_ms = 3000  # 3 seconds timeout
        elif cfg.payload_size > 1000:  # If payload is larger than 1KB
            test_timeout_ms = 2000  # 2 seconds timeout

        test_config = {
            "host": cfg.host,
            "port": cfg.port,
            "call_timeout_ms": test_timeout_ms
        }

        # Use the optimized client for testing
        test_client = MuRPCClient(test_config)

        params = {"a": 3, "b": 4}
        response = test_client.call_sync("add", params)

        test_client.close()

        print("Server is available, starting performance test...")
    except Exception as e:
        print(f"[perf_test] ERROR: Could not connect to server at {cfg.host}:{cfg.port}, error: {str(e)}")
        print("[perf_test] Exiting test early as no server is available.")
        return 1
    
    # Setup signal handler for graceful shutdown in infinite mode
    def signal_handler(sig, frame):
        print("\nReceived interrupt signal, stopping test...")
        for stat in all_stats:
            stat.should_stop = True
        sys.exit(0)
    
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
    
    # Run test connections
    all_stats = [ConnectionStats() for _ in range(cfg.connections)]
    threads = []
    
    start_time = time.time()
    
    # Create and start threads
    for i in range(cfg.connections):
        t = Thread(target=run_connection, args=(cfg, i, all_stats[i]))
        threads.append(t)
        t.start()
    
    # Wait for all threads to complete (or handle infinite mode)
    if cfg.infinite_mode:
        print("Running infinite test... Press Ctrl+C to stop")
        
        # In infinite mode, periodically report stats
        prev_resp = 0
        prev_bytes_sent = 0
        prev_bytes_recv = 0
        last_report_time = start_time
        
        try:
            while True:
                time.sleep(10)  # Report every 10 seconds
                
                now = time.time()
                total_duration_sec = now - start_time
                interval_duration_sec = now - last_report_time
                
                total_resp = sum(s.total_responses for s in all_stats)
                total_bytes_sent = sum(s.total_bytes_sent for s in all_stats)
                total_bytes_recv = sum(s.total_bytes_recv for s in all_stats)
                
                interval_resp = total_resp - prev_resp
                interval_bytes_sent = total_bytes_sent - prev_bytes_sent
                interval_bytes_recv = total_bytes_recv - prev_bytes_recv
                
                prev_resp = total_resp
                prev_bytes_sent = total_bytes_sent
                prev_bytes_recv = total_bytes_recv
                
                rps = interval_resp / interval_duration_sec if interval_duration_sec > 0 else 0
                print("=== GLOBAL STATS ===")
                print(f"Total duration: {total_duration_sec:.2f} s")
                print(f"Global RPS: {rps:.2f}")
                print(f"Total responses: {total_resp}")
                active_connections = sum(1 for s in all_stats if not s.should_stop)
                print(f"Active connections: {active_connections}/{cfg.connections}")
                mbps_sent = (interval_bytes_sent * 8.0) / (interval_duration_sec * 1e6) if interval_duration_sec > 0 else 0
                mbps_recv = (interval_bytes_recv * 8.0) / (interval_duration_sec * 1e6) if interval_duration_sec > 0 else 0
                print(f"Sent: {mbps_sent:.2f} Mbps")
                print(f"Recv: {mbps_recv:.2f} Mbps")

                # Note: In infinite mode, we don't calculate detailed latency metrics since we can't store all request times
                # The performance test would consume too much memory storing all request times indefinitely

                print("===================")
                
                last_report_time = now
                
                # If all connections have stopped, exit the test
                if active_connections == 0:
                    print("[perf_test] All connections failed, exiting test")
                    break
        except KeyboardInterrupt:
            print("\nReceived interrupt signal, stopping test...")
            for stat in all_stats:
                stat.should_stop = True
    else:
        # Wait for all threads to complete
        for t in threads:
            t.join()
        
        end_time = time.time()
        
        # Aggregate results
        total_req = sum(s.total_requests for s in all_stats)
        total_resp = sum(s.total_responses for s in all_stats)
        total_bytes_sent = sum(s.total_bytes_sent for s in all_stats)
        total_bytes_recv = sum(s.total_bytes_recv for s in all_stats)
        all_ok = all(s.success for s in all_stats)
        
        # Calculate detailed latency metrics from individual request times
        all_request_times = []
        for s in all_stats:
            all_request_times.extend([t * 1000 for t in s.request_times])  # Convert to ms

        if all_request_times:
            all_request_times.sort()
            total_times = len(all_request_times)

            min_latency = all_request_times[0] if total_times > 0 else 0
            max_latency = all_request_times[-1] if total_times > 0 else 0
            avg_latency = sum(all_request_times) / total_times if total_times > 0 else 0

            # Calculate percentiles
            p50_idx = int(total_times * 0.5)
            p90_idx = int(total_times * 0.9)
            p95_idx = int(total_times * 0.95)
            p99_idx = int(total_times * 0.99)

            p50_latency = all_request_times[p50_idx] if p50_idx < total_times else 0
            p90_latency = all_request_times[p90_idx] if p90_idx < total_times else 0
            p95_latency = all_request_times[p95_idx] if p95_idx < total_times else 0
            p99_latency = all_request_times[p99_idx] if p99_idx < total_times else 0
        else:
            min_latency = max_latency = avg_latency = p50_latency = p90_latency = p95_latency = p99_latency = 0
        
        # Check if all connections failed due to connection issues
        if total_resp == 0:
            all_connection_failed = all(s.total_requests == 0 for s in all_stats)
            if all_connection_failed:
                print(f"[perf_test] ERROR: All connections failed to establish. Is the server running at {cfg.host}:{cfg.port}?")
                return 1
            
            print(f"[perf_test] WARNING: Connections established but no responses received. Is the server running at {cfg.host}:{cfg.port} and properly configured?")
        
        total_duration_sec = end_time - start_time
        rps = total_resp / total_duration_sec if total_duration_sec > 0 else 0
        mbps_sent = (total_bytes_sent * 8.0) / (total_duration_sec * 1e6) if total_duration_sec > 0 else 0
        mbps_recv = (total_bytes_recv * 8.0) / (total_duration_sec * 1e6) if total_duration_sec > 0 else 0
        
        print(f"Total duration: {total_duration_sec:.2f} s")
        print(f"Requests per second (RPS): {rps:.2f}")
        print(f"Sent: {mbps_sent:.2f} Mbps")
        print(f"Recv: {mbps_recv:.2f} Mbps")
        print(f"Latency per request: min={min_latency:.2f} ms, avg={avg_latency:.2f} ms, max={max_latency:.2f} ms")
        print(f"Latency percentiles: p50={p50_latency:.2f} ms, p90={p90_latency:.2f} ms, p95={p95_latency:.2f} ms, p99={p99_latency:.2f} ms")
        print(f"Total requests: {total_req}, responses: {total_resp}")
        print(f"[perf-test] {'PASSED' if all_ok else 'FAILED'}")
        
        return 0 if all_ok else 1


if __name__ == "__main__":
    sys.exit(main())
