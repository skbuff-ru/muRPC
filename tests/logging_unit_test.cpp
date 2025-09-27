// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
// tests/logging_unit_test.cpp
#include <muRPC/server.hpp>
#include <iostream>
#include <fstream>
#include <sstream>
#include <string>
#include <memory>
#include <chrono>
#include <thread>
#include <cassert>
#include <streambuf>

// Include the logger and log headers directly
#include "src/logger.hpp"
#include "src/log.hpp"

// Custom stream buffer to capture std::cout output
class CoutCapture : public std::streambuf {
public:
    CoutCapture() : captured_() {
        old_buf_ = std::cout.rdbuf(this);
    }

    ~CoutCapture() {
        std::cout.rdbuf(old_buf_);
    }

    std::string getCaptured() const {
        return captured_.str();
    }

protected:
    int overflow(int c) override {
        captured_ << static_cast<char>(c);
        return c;
    }

private:
    std::streambuf* old_buf_;
    std::ostringstream captured_;
};

// Test to verify logging functionality works as expected
int main() {
    int tests_passed = 0;
    int total_tests = 0;
    
    std::cout << "Testing logging functionality...\n\n";
    
    // Test 0: Check if MURPC_LOGGING is enabled
#ifdef MURPC_LOGGING
    std::cout << "MURPC_LOGGING is enabled at compile time\n";
    total_tests++;
    tests_passed++;
#else
    std::cout << "MURPC_LOGGING is NOT enabled at compile time - using disabled macros\n";
    total_tests++;
    tests_passed++;  // Still a valid state, just with logging disabled
#endif
    
    // Test 1: Verify original MURPC_LOG still works
    std::cout << "\nTest 1: Original MURPC_LOG macro\n";
    total_tests++;
    
    {
        CoutCapture capture;
        // Temporarily set level to DEBUG to ensure DEBUG messages are shown
#ifdef MURPC_LOGGING
        muRPC::Logger::instance().set_level(muRPC::LogLevel::DEBUG);
#endif
        LOG_DEBUG("Original debug logging test: " << 123);
        std::string output = capture.getCaptured();
        
#ifdef MURPC_LOGGING
        if (output.find("Original debug logging test: 123") != std::string::npos) {
            std::cout << "Original MURPC_LOG macro functional\n";
            tests_passed++;
        } else {
            std::cout << "Original MURPC_LOG macro not working as expected\n";
        }
#else
        if (output.empty()) {
            std::cout << "Original MURPC_LOG macro properly disabled\n";
            tests_passed++;
        } else {
            std::cout << "Original MURPC_LOG macro not properly disabled\n";
        }
#endif
    }
    
    // Test 2: Verify new structured logging macros work
    std::cout << "\nTest 2: New structured event logging macros\n";
    total_tests++;
    
    {
        CoutCapture capture;
        // Test new event logging macros
        LOG_INFO("Testing LOG_INFO macro");
        LOG_WARN("Testing LOG_WARN macro");
        LOG_ERROR("Testing LOG_ERROR macro");
        LOG_DEBUG("Testing LOG_DEBUG macro");
        std::string output = capture.getCaptured();
        
#ifdef MURPC_LOGGING
        // Check that output contains expected structured logs
        bool has_info = output.find("[INFO]") != std::string::npos;
        bool has_warn = output.find("[WARN]") != std::string::npos;
        bool has_error = output.find("[ERROR]") != std::string::npos;
        bool has_core = output.find("[CORE]") != std::string::npos;

        if (has_info && has_warn && has_error && has_core) {
            std::cout << "New structured logging macros functional\n";
            tests_passed++;
        } else {
            std::cout << "New structured logging macros not working as expected\n";
            std::cout << "  Output captured: " << output << std::endl;
        }
#else
        if (output.empty()) {
            std::cout << "New structured logging macros properly disabled\n";
            tests_passed++;
        } else {
            std::cout << "New structured logging macros not properly disabled\n";
            std::cout << "  Output captured: " << output << std::endl;
        }
#endif
    }
    
    // Test 3: Test logger level functionality
    std::cout << "\nTest 3: Direct logger level functionality\n";
    total_tests++;
    
    auto& logger = muRPC::Logger::instance();
    logger.set_level(muRPC::LogLevel::DEBUG);
    logger.set_enabled(true);
    
    {
        CoutCapture capture;
        logger.log(muRPC::LogLevel::INFO, "TEST", "Direct logger test - INFO level");
        logger.log(muRPC::LogLevel::DEBUG, "TEST", "Direct logger test - DEBUG level");
        logger.log(muRPC::LogLevel::ERROR, "TEST", "Direct logger test - ERROR level");
        logger.log(muRPC::LogLevel::WARN, "TEST", "Direct logger test - WARN level");
        std::string output_level_test = capture.getCaptured();
        
#ifdef MURPC_LOGGING
        bool has_info_level = output_level_test.find("Direct logger test - INFO level") != std::string::npos;
        bool has_debug_level = output_level_test.find("Direct logger test - DEBUG level") != std::string::npos;
        bool has_error_level = output_level_test.find("Direct logger test - ERROR level") != std::string::npos;
        bool has_warn_level = output_level_test.find("Direct logger test - WARN level") != std::string::npos;
        
        if (has_info_level && has_debug_level && has_error_level && has_warn_level) {
            std::cout << "Direct logger level functionality works\n";
            tests_passed++;
        } else {
            std::cout << "Direct logger level functionality not working as expected\n";
        }
#else
        if (output_level_test.empty()) {
            std::cout << "Direct logger properly disabled\n";
            tests_passed++;
        } else {
            std::cout << "Direct logger not properly disabled\n";
        }
#endif
    }
    
    // Test 4: Test logger level filtering
    std::cout << "\nTest 4: Level filtering functionality\n";
    total_tests++;
    
    // Test level filtering - only WARN and above should show with WARN level setting
    logger.set_level(muRPC::LogLevel::WARN);
    
    {
        CoutCapture capture;
        logger.log(muRPC::LogLevel::INFO, "TEST", "This should be filtered out");
        logger.log(muRPC::LogLevel::DEBUG, "TEST", "This should be filtered out");
        logger.log(muRPC::LogLevel::ERROR, "TEST", "This should show");
        logger.log(muRPC::LogLevel::WARN, "TEST", "This should show");
        std::string output_filtering = capture.getCaptured();
        
#ifdef MURPC_LOGGING
        bool has_filtered_out = output_filtering.find("This should be filtered out") == std::string::npos;
        bool has_should_show = output_filtering.find("This should show") != std::string::npos;
        
        if (has_filtered_out && has_should_show) {
            std::cout << "Level filtering functional\n";
            tests_passed++;
        } else {
            std::cout << "Level filtering not working as expected\n";
            std::cout << "  Output: " << output_filtering << std::endl;
        }
#else
        if (output_filtering.empty()) {
            std::cout << "Level filtering properly disabled\n";
            tests_passed++;
        } else {
            std::cout << "Level filtering not properly disabled\n";
        }
#endif
    }
    
    // Test 5: Test with logging configuration in server constructor (without starting server indefinitely)
    std::cout << "\nTest 5: Server constructor with logging configuration\n";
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
            
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
            server.stop();
        }  // Server destroyed here
        
        std::cout << "Server constructor with logging configuration functional\n";
        tests_passed++;
        
    } catch (const std::exception& e) {
        std::cerr << "Server test failed: " << e.what() << std::endl;
    }
    
    // Test 6: Verify logger output file functionality
    std::cout << "\nTest 6: Logger output file functionality\n";
    total_tests++;
    
    try {
#ifdef MURPC_LOGGING
        // With logging enabled, verify file output works
        auto& file_logger = muRPC::Logger::instance();
        file_logger.set_output_file("test_log_output.txt");
        file_logger.set_level(muRPC::LogLevel::DEBUG);
        file_logger.set_enabled(true);
        
        // Log something
        LOG_INFO("This should appear in the log file");
        LOG_ERROR("This should also appear in the log file");
        
        // Close the file by disabling
        file_logger.set_output_file("");
        
        // Verify file was created and contains expected content
        std::ifstream log_file("test_log_output.txt");
        if (log_file.is_open()) {
            std::string content;
            std::string line;
            bool found_info = false;
            bool found_error = false;
            
            while (std::getline(log_file, line)) {
                if (line.find("[CORE]") != std::string::npos &&
                    line.find("This should appear in the log file") != std::string::npos) {
                    found_info = true;
                }
                if (line.find("[CORE]") != std::string::npos &&
                    line.find("This should also appear in the log file") != std::string::npos) {
                    found_error = true;
                }
            }
            
            if (found_info && found_error) {
                std::cout << "Logger file output functionality works\n";
                tests_passed++;
            } else {
                std::cout << "Logger file output not working as expected\n";
            }
        } else {
            std::cout << "Could not open log file for verification\n";
        }
#else
        // With logging disabled, verify the no-op behavior of file logging
        auto& file_logger = muRPC::Logger::instance();
        file_logger.set_output_file("test_log_output_disabled.txt");
        file_logger.set_level(muRPC::LogLevel::DEBUG);
        file_logger.set_enabled(true);
        
        // Log something - these should be no-ops when MURPC_LOGGING is disabled
        LOG_INFO("This should not appear when logging is disabled");
        LOG_ERROR("This should also not appear when logging is disabled");
        
        // Close the file by disabling
        file_logger.set_output_file("");
        
        // When logging is disabled, the file may exist but should be empty since log calls are no-ops
        std::ifstream log_file("test_log_output_disabled.txt");
        if (log_file.is_open()) {
            // Check if file is empty (should be if logging was disabled)
            std::string content;
            std::getline(log_file, content);
            log_file.close();
            
            if (content.empty()) {
                std::cout << "Logger properly disabled (file exists but no content when logging disabled)\n";
                tests_passed++;
            } else {
                std::cout << "Logger was not properly disabled (content found when logging disabled)\n";
            }
        } else {
            // File might not exist if no operations were performed on it
            std::cout << "Logger properly disabled (no file operations when logging disabled)\n";
            tests_passed++;
        }
#endif
        
        // Clean up the test file
        std::remove("test_log_output.txt");
        std::remove("test_log_output_disabled.txt");
    } catch (const std::exception& e) {
        std::cerr << "File logging test failed: " << e.what() << std::endl;
    }
    
    // Test 7: Validate log level enum values
    std::cout << "\nTest 7: Validate LogLevel enum values\n";
    total_tests++;
    
    if (static_cast<int>(muRPC::LogLevel::ERROR) == 0 &&
        static_cast<int>(muRPC::LogLevel::WARN) == 1 &&
        static_cast<int>(muRPC::LogLevel::INFO) == 2 &&
        static_cast<int>(muRPC::LogLevel::DEBUG) == 3) {
        std::cout << "LogLevel enum values are correctly ordered\n";
        tests_passed++;
    } else {
        std::cout << "LogLevel enum values are not as expected\n";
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