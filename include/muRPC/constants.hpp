// include/muRPC/constants.hpp
// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
#pragma once
#include <string_view>

namespace muRPC {

// Write batching constants for performance optimization
constexpr size_t WRITE_BATCHING_SMALL_MESSAGE_THRESHOLD = 1024;  // Messages smaller than this may be batched
constexpr size_t WRITE_BATCHING_MAX_COMBINED_SIZE = 4096;        // Maximum size of combined batched messages

// Default message delimiter - can be overridden at compile time or runtime
#ifndef MURPC_DEFAULT_MESSAGE_DELIMITER
#define MURPC_DEFAULT_MESSAGE_DELIMITER "\xE2\x9B\x94"  // Unicode symbol ⛔
#endif
constexpr std::string_view DEFAULT_MESSAGE_DELIMITER = MURPC_DEFAULT_MESSAGE_DELIMITER;

} // namespace muRPC
