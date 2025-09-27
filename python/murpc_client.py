# SPDX-License-Identifier: MIT
# SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
"""
Python client for muRPC - A lightweight C++ Remote Procedure Call library with JSON-RPC functionality.

This module provides a simple Python implementation of the muRPC client that can communicate with
the C++ muRPC server using JSON-RPC 2.0 protocol.
"""

import json
import threading
import time
from typing import Dict, Any, Callable, Optional, Union
from uuid import uuid4
import socket
import queue
from concurrent.futures import ThreadPoolExecutor


class JsonRpcException(Exception):
    """Base exception for JSON-RPC errors."""
    def __init__(self, code: int, message: str, data: Optional[Any] = None):
        self.code = code
        self.message = message
        self.data = data
        super().__init__(f"JSON-RPC Error {code}: {message}")


class ConnectionPool:
    """
    Connection pool for muRPC clients to reuse connections efficiently.
    """
    def __init__(self, host: str, port: int, max_connections: int = 10):
        self.host = host
        self.port = port
        self.max_connections = max_connections
        self.pool = []
        self.active_connections = 0
        self.lock = threading.Lock()
        
    def get_connection(self):
        """Get a connection from the pool or create a new one."""
        with self.lock:
            if self.pool:
                # Return an existing connection from the pool
                return self.pool.pop()
            
            if self.active_connections < self.max_connections:
                # Create a new connection
                conn = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)  # Disable Nagle's algorithm
                conn.connect((self.host, self.port))
                self.active_connections += 1
                return conn
            
            # If pool is full, just create a temporary connection
            conn = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)  # Disable Nagle's algorithm
            conn.connect((self.host, self.port))
            return conn
    
    def return_connection(self, conn):
        """Return a connection to the pool."""
        with self.lock:
            if len(self.pool) < self.max_connections and conn.fileno() != -1:  # Check if socket is still valid
                self.pool.append(conn)
            else:
                # Close the connection if pool is full or socket is invalid
                try:
                    conn.close()
                except OSError as e:
                    # Log specific socket errors for debugging
                    print(f"[CONNECTION_POOL] Error closing connection: {e}")
                except Exception as e:
                    # Log any other unexpected errors
                    print(f"[CONNECTION_POOL] Unexpected error closing connection: {e}")
                if len(self.pool) >= self.max_connections:
                    self.active_connections -= 1


class MuRPCClient:
    """
    Python client for muRPC server.
    """

    def __init__(self, config: Union[str, Dict], connection_lost_handler: Optional[Callable] = None):
        """
        Initialize the optimized muRPC client.

        Args:
            config: Configuration dictionary or JSON string
            connection_lost_handler: Optional callback for connection loss
        """
        # Use standard json library
        self._json_loads = json.loads
        self._json_dumps = lambda obj: json.dumps(obj, separators=(',', ':'))
        self._use_fast_json = False

        # Parse config
        if isinstance(config, str):
            self.config = self._json_loads(config)
        else:
            self.config = config.copy()

        # Set defaults
        self.host = self.config.get('host', '127.0.0.1')
        self.port = self.config.get('port', 8080)
        self.client_id = self.config.get('client_id', '')
        self.call_timeout_ms = self.config.get('call_timeout_ms', 30000)
        self.keepalive_interval_ms = self.config.get('keepalive_interval_ms', 2000)
        self.message_delimiter = self.config.get('message_delimiter', '⛔')
        self.max_pool_connections = self.config.get('max_pool_connections', 10)

        # Connection setup
        self.connection_lost_handler = connection_lost_handler
        self.running = False

        # Connection pool for better performance
        self.connection_pool = ConnectionPool(self.host, self.port, self.max_pool_connections)
        
        # Get initial connection from pool
        self.socket = self.connection_pool.get_connection()
        
        # Threading and synchronization
        self.lock = threading.RLock()
        self.read_buffer = ""
        self.pending_calls = {}  # id -> (callback, timeout_time)
        self.notification_handlers = {}  # method -> callback
        self.method_handlers = {}  # method -> callback

        # Queue for outgoing messages
        self.write_queue = queue.Queue()
        
        # Thread management
        self.recv_thread = None
        self.send_thread = None
        self.timeout_thread = None

        # Start client threads
        self._start_threads()

        # Register client if specified in config
        if 'client_id' in self.config:
            self.register_client(self.config['client_id'])

    def _start_threads(self):
        """Start all client threads."""
        self.running = True
        self.recv_thread = threading.Thread(target=self._recv_loop, daemon=True)
        self.send_thread = threading.Thread(target=self._send_loop, daemon=True)
        self.timeout_thread = threading.Thread(target=self._timeout_manager, daemon=True)

        self.recv_thread.start()
        self.send_thread.start()
        self.timeout_thread.start()

    def _recv_loop(self):
        """Main receive loop for processing incoming messages."""
        while self.running:
            try:
                data = self.socket.recv(8192)
                if not data:
                    # Connection closed by server
                    self._handle_connection_lost()
                    return

                self.read_buffer += data.decode('utf-8')

                # Process complete messages separated by delimiter
                while self.message_delimiter in self.read_buffer:
                    message, self.read_buffer = self.read_buffer.split(self.message_delimiter, 1)
                    if message.strip():  # Ignore empty messages
                        self._process_message(message.strip())
            except socket.error:
                self._handle_connection_lost()
                return
            except UnicodeDecodeError:
                # Skip malformed data
                continue
            except Exception as e:
                if self.running:
                    print(f"[CLIENT] Receive error: {str(e)}")
                    time.sleep(0.1)

    def _process_message(self, message: str):
        """Process an incoming JSON-RPC message."""
        try:
            msg = self._json_loads(message)

            # Handle response to our request (has "id", no "method")
            if "id" in msg and "method" not in msg:
                self._handle_response(msg)
            # Handle incoming method call (has "method" and "id")
            elif "method" in msg and "id" in msg:
                self._handle_call(msg)
            # Handle notification (has "method", no "id")
            elif "method" in msg and "id" not in msg:
                self._handle_notification(msg)
        except json.JSONDecodeError:
            print(f"[CLIENT] Invalid JSON received: {message}")
        except Exception as e:
            print(f"[CLIENT] Error processing message: {str(e)}")

    def _handle_response(self, msg: Dict):
        """Handle response to an outgoing call."""
        msg_id = str(msg.get("id", ""))

        with self.lock:
            if msg_id in self.pending_calls:
                callback, _ = self.pending_calls.pop(msg_id)

        if callback:
            # Execute callback
            callback(msg)

    def _handle_call(self, msg: Dict):
        """Handle incoming method call."""
        method = msg.get("method", "")
        params = msg.get("params", [])

        result = None
        error = None

        with self.lock:
            if method in self.method_handlers:
                try:
                    handler = self.method_handlers[method]
                    result = handler(params)
                except Exception as e:
                    error = {
                        "code": -32603,  # Internal error
                        "message": f"Method handler error: {str(e)}"
                    }
            else:
                error = {
                    "code": -32601,  # Method not found
                    "message": f"Method '{method}' not found on client side"
                }

        # Send response
        response = {
            "jsonrpc": "2.0",
            "id": msg["id"]
        }

        if error:
            response["error"] = error
        else:
            response["result"] = result

        self._send_json(response)

    def _handle_notification(self, msg: Dict):
        """Handle incoming notification."""
        method = msg.get("method", "")
        params = msg.get("params", {})

        with self.lock:
            if method in self.notification_handlers:
                handler = self.notification_handlers[method]
                # Execute handler
                handler(params)

    def _send_loop(self):
        """Main send loop for outgoing messages."""
        while self.running:
            try:
                # Get message from queue with timeout
                try:
                    message = self.write_queue.get(timeout=0.1)
                    if message is None:  # Sentinel value to stop thread
                        break
                    self._send_raw(message)
                    self.write_queue.task_done()
                except queue.Empty:
                    continue
            except Exception as e:
                if self.running:
                    print(f"[CLIENT] Send loop error: {str(e)}")
                    time.sleep(0.1)

    def _send_raw(self, data: str):
        """Send raw data to the server."""
        if not self.running or not self.socket:
            return

        try:
            self.socket.sendall(data.encode('utf-8'))
        except socket.error as e:
            print(f"[CLIENT] Send error: {str(e)}")
            self._handle_connection_lost()

    def _send_json(self, obj: Dict):
        """Send a JSON object to the server."""
        try:
            json_str = self._json_dumps(obj)
            message = json_str + self.message_delimiter
            self.write_queue.put(message)
        except Exception as e:
            print(f"[CLIENT] Error serializing JSON: {str(e)}")

    def _timeout_manager(self):
        """Manage timeouts for pending calls."""
        while self.running:
            time.sleep(0.1)  # Check every 100ms

            current_time = time.time()
            timed_out_calls = []

            with self.lock:
                for msg_id, (callback, timeout_time) in list(self.pending_calls.items()):
                    if current_time >= timeout_time:
                        timed_out_calls.append((msg_id, callback))
                        del self.pending_calls[msg_id]

            # Execute timeout callbacks outside the lock
            for msg_id, callback in timed_out_calls:
                error_response = {
                    "jsonrpc": "2.0",
                    "id": msg_id,
                    "error": {
                        "code": -32000,  # Custom timeout error
                        "message": "Call timeout"
                    }
                }
                if callback:
                    callback(error_response)

    def _handle_connection_lost(self):
        """Handle connection loss."""
        if not self.running:
            return

        self.running = False

        # Cancel all pending calls with a connection lost error
        with self.lock:
            for msg_id, (callback, _) in list(self.pending_calls.items()):
                if callback:
                    try:
                        callback({
                            "jsonrpc": "2.0",
                            "id": msg_id,
                            "error": {
                                "code": -32001,  # Custom connection lost error
                                "message": "Connection lost"
                            }
                        })
                    except Exception as e:
                        print(f"[CLIENT] Error in callback for pending call {msg_id}: {str(e)}")
            self.pending_calls.clear()

        # Close the socket
        try:
            if self.socket:
                self.socket.close()
        except OSError as e:
            print(f"[CLIENT] Error closing socket: {str(e)}")
        except Exception as e:
            print(f"[CLIENT] Unexpected error closing socket: {str(e)}")

        # Notify connection lost handler
        if self.connection_lost_handler:
            try:
                self.connection_lost_handler()
            except Exception as e:
                print(f"[CLIENT] Error in connection lost handler: {str(e)}")

    def call(self, method: str, params: Any, callback: Callable[[Dict], None]):
        """
        Asynchronously call a method on the server.
        """
        call_id = str(uuid4())

        # Calculate timeout time
        timeout_time = time.time() + (self.call_timeout_ms / 1000.0)

        # Store pending call
        with self.lock:
            self.pending_calls[call_id] = (callback, timeout_time)

        # Send request
        request = {
            "jsonrpc": "2.0",
            "method": method,
            "params": params,
            "id": call_id
        }

        self._send_json(request)

    def call_sync(self, method: str, params: Any = None) -> Dict:
        """
        Synchronously call a method on the server.
        """
        result = {}
        finished = threading.Event()

        def callback(response):
            result['response'] = response
            finished.set()

        self.call(method, params or [], callback)

        # Wait for response with timeout
        if not finished.wait(timeout=self.call_timeout_ms / 1000.0):
            return {
                "jsonrpc": "2.0",
                "id": None,
                "error": {
                    "code": -32000,  # Custom timeout error
                    "message": "Call timeout"
                }
            }

        return result['response']

    def register_client(self, client_id: str) -> Dict:
        """Register this client with the server."""
        self.client_id = client_id
        params = {"client_id": client_id}
        return self.call_sync("rpcbus.registerClient", params)

    def register_method(self, method: str, handler: Callable[[Any], Any]) -> Dict:
        """Register a method that can be called by other clients."""
        with self.lock:
            self.method_handlers[method] = handler

        params = {"method": method}
        return self.call_sync("rpcbus.registerMethod", params)

    def notify(self, method: str, params: Any = None):
        """Send a notification to the server (fire-and-forget)."""
        notification = {
            "jsonrpc": "2.0",
            "method": method,
            "params": params or {}
        }

        self._send_json(notification)

    def subscribe_notification(self, event: str, callback: Callable[[Any], None]) -> Dict:
        """Subscribe to notifications from the server."""
        with self.lock:
            self.notification_handlers[event] = callback

        params = {"event": event}
        response = self.call_sync("rpcbus.subscribe", params)

        if not response.get("result"):
            # If subscription failed, remove the handler
            with self.lock:
                self.notification_handlers.pop(event, None)

        return response

    def unsubscribe_notification(self, event: str) -> Dict:
        """Unsubscribe from notifications."""
        with self.lock:
            self.notification_handlers.pop(event, None)

        params = {"event": event}
        return self.call_sync("rpcbus.unsubscribe", params)

    def close(self):
        """Close the client connection and clean up resources."""
        if not self.running:
            return

        self.running = False

        # Return the connection to the pool instead of closing it
        if self.socket:
            self.connection_pool.return_connection(self.socket)

        # Close all threads by adding a sentinel value to the queue
        try:
            self.write_queue.put(None)  # Sentinel to stop send thread
        except:
            pass

    def __enter__(self):
        """Context manager entry."""
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        """Context manager exit."""
        self.close()


def create_client(config_json: str, connection_lost_handler: Optional[Callable] = None):
    """
    Create a muRPC client from a JSON configuration string.

    Args:
        config_json: JSON string with client configuration
        connection_lost_handler: Optional callback for connection loss

    Returns:
        MuRPCClient instance
    """
    return MuRPCClient(config_json, connection_lost_handler)
