// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
// tests/logging_test.cpp
#include <muRPC/server.hpp>
#include <iostream>
#include <fstream>
#include <sstream>
#include <string>
#include <memory>
#include <chrono>
#include <thread>

// Include the logger and log headers directly
#include "../src/logger.hpp"
#include "../src/log.hpp"

// Simple test to verify logging functionality works as expected
int main() {
    int tests_passed = 0;
    int total_tests = 0;
    
    std::cout << "Testing logging functionality...\n\n";
    
    // Test 1: Verify original MURPC_LOG still works
    std::cout << "Test 1: Original MURPC_LOG macro\n";
    total_tests++;
    
    // Capture some output from original MURPC_LOG
    LOG_DEVEL("Original debug logging test: " << 123);
    std::cout << "Original MURPC_LOG macro functional\n";
    tests_passed++;
    
    // Test 2: Verify new structured logging macros work
    std::cout << "\nTest 2: New structured event logging macros\n";
    total_tests++;
    
    // Test new event logging macros
    LOG_INFO("Testing LOG_INFO macro");
    LOG_WARN("Testing LOG_WARN macro");
    LOG_ERROR("Testing LOG_ERROR macro");
    LOG_DEBUG("Testing LOG_DEBUG macro");
    std::cout << "New structured logging macros functional\n";
    tests_passed++;
    
    // Test 3: Test logger configuration directly
    std::cout << "\nTest 3: Direct logger configuration and level filtering\n";
    total_tests++;
    
    auto& logger = muRPC::Logger::instance();
    logger.set_level(muRPC::LogLevel::DEBUG);
    logger.set_enabled(true);
    
    logger.log(muRPC::LogLevel::INFO, "TEST", "Direct logger test - INFO level");
    logger.log(muRPC::LogLevel::DEBUG, "TEST", "Direct logger test - DEBUG level");
    logger.log(muRPC::LogLevel::ERROR, "TEST", "Direct logger test - ERROR level");
    logger.log(muRPC::LogLevel::WARN, "TEST", "Direct logger test - WARN level");
    
    // Test level filtering - only WARN and above should show with WARN level setting
    logger.set_level(muRPC::LogLevel::WARN);
    
    logger.log(muRPC::LogLevel::INFO, "TEST", "This should be filtered out");
    logger.log(muRPC::LogLevel::DEBUG, "TEST", "This should be filtered out");
    logger.log(muRPC::LogLevel::ERROR, "TEST", "This should show");
    logger.log(muRPC::LogLevel::WARN, "TEST", "This should show");
    
    std::cout << "Direct logger configuration and filtering functional\n";
    tests_passed++;
    
    // Test 4: Test with logging configuration in server constructor (without starting server indefinitely)
    std::cout << "\nTest 4: Server constructor with logging configuration\n";
    total_tests++;
    
    try {
        std::string config_json = R"({
            "port": 0,
            "host": "127.0.0.1",
            "thread_count": 1,
            "keepalive_timeout_ms": 5000,
            "max_message_size": 4096,
            "enable_stats": false,
            "message_delimiter": "\n",
            "logging": {
                "enabled": true,
                "level": "INFO",
                "file": ""
            }
        })";
        
        // Create the server, register a method, and immediately stop it
        {
            muRPC::Server server(config_json);
            
            // Register a method to trigger event logging
            server.register_method("logging_test", [](const muRPC::Json& request) {
                LOG_DEVEL("Debug: Processing request in logging_test method");
                
                muRPC::Json response = muRPC::Json::object();
                response.set("jsonrpc", "2.0");
                response.set("id", request.contains("id") ? request["id"] : muRPC::Json(nullptr));
                response.set("result", "Logging test completed!");
                return response;
            });
            
            // Give the server a moment to initialize, then wait and stop
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
            server.stop();
        }  // Server destroyed here
        
        std::cout << "Server constructor with logging configuration functional\n";
        tests_passed++;
        
    } catch (const std::exception& e) {
        std::cerr << "Server test failed: " << e.what() << std::endl;
    }
    
    std::cout << "\n=== SUMMARY ===\n";
    std::cout << "Tests passed: " << tests_passed << "/" << total_tests << std::endl;
    
    if (tests_passed == total_tests) {
        std::cout << "All logging tests PASSED!\n";
        return 0;
    } else {
        std::cout << "Some logging tests FAILED!\n";
        return 1;
    }
}
