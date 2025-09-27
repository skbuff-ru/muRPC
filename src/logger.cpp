// src/logger.cpp
// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
#include "logger.hpp"
#include <chrono>
#include <iomanip>
#include <sstream>

namespace muRPC {

void Logger::log(LogLevel level, const std::string& component, const std::string& message) {
#ifdef MURPC_LOGGING
    std::lock_guard<std::mutex> lock(mutex_);
    
    if (!enabled_ || level > level_) {
        return; // Skip logging if disabled or level too low
    }

    std::string timestamp = get_timestamp();
    std::string level_str = log_level_to_string(level);
    
    std::string log_msg = timestamp + " [" + level_str + "] [" + component + "] " + message + "\n";
    
    if (use_file_ && file_.is_open()) {
        file_ << log_msg;
        file_.flush();
    } else {
        std::cout << log_msg;
        std::cout.flush();
    }
#else
    // Prevent unused parameter warnings when MURPC_LOGGING is not defined
    (void)level;
    (void)component;
    (void)message;
#endif
    // When MURPC_LOGGING is not defined, the entire function body is compiled out
    // except for the function signature, which means calls become no-ops with zero overhead
}

} // namespace muRPC