// src/log.hpp
// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
#pragma once

#include "logger.hpp"
#include <sstream>

// LOG_X macros for general logging (including connection status)
// Enable with MURPC_ENABLE_LOGGING in CMake
#ifdef MURPC_LOGGING
  #include <iostream>
  
  // General logging macros (for connection status, etc.)
  #define LOG_ERROR(...) do { \
    std::stringstream oss; \
    oss << __func__ << ":" << __LINE__ << " " << __VA_ARGS__; \
    muRPC::Logger::instance().log(muRPC::LogLevel::ERROR, "CORE", oss.str()); \
  } while(0)

  #define LOG_WARN(...) do { \
    std::stringstream oss; \
    oss << __func__ << ":" << __LINE__ << " " << __VA_ARGS__; \
    muRPC::Logger::instance().log(muRPC::LogLevel::WARN, "CORE", oss.str()); \
  } while(0)

  #define LOG_INFO(...) do { \
    std::stringstream oss; \
    oss << __func__ << ":" << __LINE__ << " " << __VA_ARGS__; \
    muRPC::Logger::instance().log(muRPC::LogLevel::INFO, "CORE", oss.str()); \
  } while(0)

  #define LOG_DEBUG(...) do { \
    std::stringstream oss; \
    oss << __func__ << ":" << __LINE__ << " " << __VA_ARGS__; \
    muRPC::Logger::instance().log(muRPC::LogLevel::DEBUG, "CORE", oss.str()); \
  } while(0)

#else
  #define LOG_ERROR(...) do { } while(0)
  #define LOG_WARN(...) do { } while(0)
  #define LOG_INFO(...) do { } while(0)
  #define LOG_DEBUG(...) do { } while(0)
#endif

// LOG_ABORT macro for logging before aborting in test builds
// Always logs the error, but only aborts when MURPC_ABORT_ON_ERROR is defined
#ifdef MURPC_ABORT_ON_ERROR
  #include <iostream>
  #include <cstdlib>
  #define LOG_ABORT(...) do { \
    std::stringstream oss; \
    oss << "[ABORT] " << __func__ << ":" << __LINE__ << " " << __VA_ARGS__; \
    std::cerr << oss.str() << std::endl; \
    std::abort(); \
  } while(0)
#else
  #include <iostream>
  #define LOG_ABORT(...) do { \
    std::stringstream oss; \
    oss << "[ABORT] " << __func__ << ":" << __LINE__ << " " << __VA_ARGS__; \
    std::cerr << oss.str() << std::endl; \
  } while(0)
#endif

// LOG_DEVEL macro for development-only logging (simple, without levels)
// Enable with MURPC_ENABLE_DEVEL_LOGGING in CMake
#ifdef MURPC_DEVEL_LOGGING
  #include <iostream>
  #define LOG_DEVEL(...) do { \
    std::stringstream oss; \
    oss << "[DEVEL] " << __func__ << ":" << __LINE__ << " " << __VA_ARGS__; \
    std::cout << oss.str() << std::endl; \
  } while(0)

#else
  #define LOG_DEVEL(...) do { } while(0)
#endif
