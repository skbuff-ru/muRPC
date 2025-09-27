// src/logger.hpp
// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
#pragma once
#include <string>
#include <iostream>
#include <fstream>
#include <mutex>
#include <chrono>

namespace muRPC {

enum class LogLevel {
    ERROR = 0,
    WARN = 1,
    INFO = 2,
    DEBUG = 3
};

class Logger {
public:
    static Logger& instance() {
        static Logger logger;
        return logger;
    }

    void set_level(LogLevel level) {
        std::lock_guard<std::mutex> lock(mutex_);
        level_ = level;
    }

    void set_output_file(const std::string& filename) {
        std::lock_guard<std::mutex> lock(mutex_);
        if (file_.is_open()) {
            file_.close();
        }
        file_.open(filename, std::ios::app);
        use_file_ = filename.empty() ? false : true;
    }

    void set_enabled(bool enabled) {
        std::lock_guard<std::mutex> lock(mutex_);
        enabled_ = enabled;
    }

    void log(LogLevel level, const std::string& component, const std::string& message);

private:
    Logger() : level_(LogLevel::INFO), enabled_(true), use_file_(false) {}
    ~Logger() {
        if (file_.is_open()) {
            file_.close();
        }
    }

    LogLevel level_;
    bool enabled_;
    bool use_file_;
    std::ofstream file_;
    std::mutex mutex_;
};

// Helper function to convert log level to string
inline std::string log_level_to_string(LogLevel level) {
    switch (level) {
        case LogLevel::ERROR: return "ERROR";
        case LogLevel::WARN:  return "WARN";
        case LogLevel::INFO:  return "INFO";
        case LogLevel::DEBUG: return "DEBUG";
        default:              return "UNKNOWN";
    }
}

// Helper function to get current timestamp
inline std::string get_timestamp() {
    auto now = std::chrono::system_clock::now();
    auto time_t = std::chrono::system_clock::to_time_t(now);
    auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
        now.time_since_epoch()) % 1000;

    char buffer[100];
    std::strftime(buffer, sizeof(buffer), "%Y-%m-%d %H:%M:%S", std::localtime(&time_t));
    char result[110];
    snprintf(result, sizeof(result), "%s.%03d", buffer, static_cast<int>(ms.count()));
    return std::string(result);
}

} // namespace muRPC