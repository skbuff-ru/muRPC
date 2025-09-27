// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
// tests/delimiter_config_test.cpp
// Test to verify delimiter functionality via configuration
#include <muRPC/client.hpp>
#include <muRPC/server.hpp>
#include <muRPC/error_codes.hpp>
#include <iostream>
#include <thread>
#include <chrono>

int main() {
    std::cout << "[DELIM-CONFIG] DEBUG: Starting test\n";
    try {
        // Test 1: Default delimiter
        {
            std::cout << "[DELIM-CONFIG] Testing default delimiter functionality...\n";
            
            const int server_port = 8095;
            
            // Start server with default delimiter
            muRPC::Json server_config = muRPC::Json::object();
            server_config.set("port", server_port);
            server_config.set("host", "127.0.0.1");
            // Don't specify message_delimiter to use default
            
            std::cout << "[DELIM-CONFIG] DEBUG: Creating first server\n";
            muRPC::Server server(server_config);
            std::cout << "[DELIM-CONFIG] DEBUG: First server created\n";
            
            // Register a test method - handler receives the full request object
            server.register_method("echo", [](const muRPC::Json& request) {
                muRPC::Json response = muRPC::Json::object();
                response.set("jsonrpc", "2.0");
                
                if (request.contains("params")) {
                    const auto& params = request["params"];
                    if (params.is_array() && params.array_size() >= 1) {
                        response.set("result", params[0]); // Echo back the first parameter
                    } else {
                        // Invalid params
                        muRPC::Json error_obj = muRPC::Json::object();
                        error_obj.set("code", static_cast<int>(muRPC::JsonRpcErrorCode::InvalidParams));
                        error_obj.set("message", "Invalid params");
                        response.set("error", error_obj);
                    }
                } else {
                    // Invalid params
                    muRPC::Json error_obj = muRPC::Json::object();
                    error_obj.set("code", static_cast<int>(muRPC::JsonRpcErrorCode::InvalidParams));
                    error_obj.set("message", "Params not found");
                    response.set("error", error_obj);
                }
                
                // Set the id from the request, or null if notification
                if (request.contains("id")) {
                    response.set("id", request["id"]);
                } else {
                    response.set("id", muRPC::Json(nullptr));
                }
                
                return response;
            });
            std::cout << "[DELIM-CONFIG] DEBUG: Handler registered for first server\n";
            
            std::cout << "[DELIM-CONFIG] DEBUG: First server ready\n";
            
            // Create client with default delimiter
            muRPC::Json client_config = muRPC::Json::object();
            client_config.set("port", server_port);
            client_config.set("host", "127.0.0.1");
            // Don't specify message_delimiter to use default
            
            std::cout << "[DELIM-CONFIG] DEBUG: Creating first client\n";
            muRPC::Client client(client_config);
            std::cout << "[DELIM-CONFIG] DEBUG: First client created\n";
            
            // Test the echo method
            std::cout << "[DELIM-CONFIG] DEBUG: Testing echo method for first server\n";
            muRPC::Json params = muRPC::Json::array();
            params.set(0, muRPC::Json("Hello, default-delimited world!"));
            muRPC::Json result = client.call_sync("echo", params);
            std::cout << "[DELIM-CONFIG] DEBUG: Echo method result received\n";
            
            if (result.contains("result") && result["result"].get_string() == "Hello, default-delimited world!") {
                std::cout << "[DELIM-CONFIG] Default delimiter: PASSED\n";
            } else {
                std::cout << "[DELIM-CONFIG] Default delimiter: FAILED\n";
                if (result.contains("error")) {
                    std::cout << "[DELIM-CONFIG] Error: " << result["error"]["message"].get_string() << "\n";
                }
                return 1;
            }
            
            std::cout << "[DELIM-CONFIG] DEBUG: Cleaning up first server and client\n";
            // Stop the server - client will be automatically destructed when going out of scope
            server.stop();
            std::this_thread::sleep_for(std::chrono::milliseconds(200));  // Allow more time for cleanup
            std::cout << "[DELIM-CONFIG] DEBUG: First server stopped and cleanup delay completed\n";
        }
        
        // Test 2: Newline delimiter
        {
            std::cout << "[DELIM-CONFIG] Testing newline delimiter functionality...\n";
            
            const std::string newline_delimiter = "\n"; // Simple newline delimiter
            const int server_port = 8096; // Use different port
            
            // Start server with newline delimiter
            muRPC::Json server_config = muRPC::Json::object();
            server_config.set("port", server_port);
            server_config.set("host", "127.0.0.1");
            server_config.set("message_delimiter", newline_delimiter);
            
            std::cout << "[DELIM-CONFIG] DEBUG: Creating second server\n";
            muRPC::Server server(server_config);
            std::cout << "[DELIM-CONFIG] DEBUG: Second server created\n";
            
            // Register a test method - handler receives the full request object
            server.register_method("echo", [](const muRPC::Json& request) {
                muRPC::Json response = muRPC::Json::object();
                response.set("jsonrpc", "2.0");
                
                if (request.contains("params")) {
                    const auto& params = request["params"];
                    if (params.is_array() && params.array_size() >= 1) {
                        response.set("result", params[0]); // Echo back the first parameter
                    } else {
                        // Invalid params
                        muRPC::Json error_obj = muRPC::Json::object();
                        error_obj.set("code", static_cast<int>(muRPC::JsonRpcErrorCode::InvalidParams));
                        error_obj.set("message", "Invalid params");
                        response.set("error", error_obj);
                    }
                } else {
                    // Invalid params
                    muRPC::Json error_obj = muRPC::Json::object();
                    error_obj.set("code", static_cast<int>(muRPC::JsonRpcErrorCode::InvalidParams));
                    error_obj.set("message", "Params not found");
                    response.set("error", error_obj);
                }
                
                // Set the id from the request, or null if notification
                if (request.contains("id")) {
                    response.set("id", request["id"]);
                } else {
                    response.set("id", muRPC::Json(nullptr));
                }
                
                return response;
            });
            std::cout << "[DELIM-CONFIG] DEBUG: Handler registered for second server\n";
            
            std::cout << "[DELIM-CONFIG] DEBUG: Second server ready\n";
            
            // Create client with newline delimiter
            muRPC::Json client_config = muRPC::Json::object();
            client_config.set("port", server_port);
            client_config.set("host", "127.0.0.1");
            client_config.set("message_delimiter", newline_delimiter);
            
            std::cout << "[DELIM-CONFIG] DEBUG: Creating second client\n";
            muRPC::Client client(client_config);
            std::cout << "[DELIM-CONFIG] DEBUG: Second client created\n";
            
            // Test the echo method
            std::cout << "[DELIM-CONFIG] DEBUG: Testing echo method for second server\n";
            muRPC::Json params = muRPC::Json::array();
            params.set(0, muRPC::Json("Hello, newline-delimited world!"));
            muRPC::Json result = client.call_sync("echo", params);
            std::cout << "[DELIM-CONFIG] DEBUG: Echo method result for second server received\n";
            
            if (result.contains("result") && result["result"].get_string() == "Hello, newline-delimited world!") {
                std::cout << "[DELIM-CONFIG] Newline delimiter: PASSED\n";
            } else {
                std::cout << "[DELIM-CONFIG] Newline delimiter: FAILED\n";
                if (result.contains("error")) {
                    std::cout << "[DELIM-CONFIG] Error: " << result["error"]["message"].get_string() << "\n";
                }
                return 1;
            }
            
            std::cout << "[DELIM-CONFIG] DEBUG: Cleaning up second server and client\n";
            // Stop the server - client will be automatically destructed when going out of scope
            server.stop();
            std::this_thread::sleep_for(std::chrono::milliseconds(200));  // Allow more time for cleanup
            std::cout << "[DELIM-CONFIG] DEBUG: Second server stopped and cleanup delay completed\n";
        }
        
        std::cout << "[DELIM-CONFIG] PASSED: Config-based delimiter functionality works correctly\n";
        std::cout << "[DELIM-CONFIG] DEBUG: Returning from main\n";
        return 0; // All tests passed
        
    } catch (const std::exception& e) {
        std::cerr << "[DELIM-CONFIG] Exception: " << e.what() << std::endl;
        return 1;
    }
}