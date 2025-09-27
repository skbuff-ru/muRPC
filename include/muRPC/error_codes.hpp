// include/muRPC/error_codes.hpp
// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
#pragma once

namespace muRPC {

enum class JsonRpcErrorCode : int {
    ParseError          = -32700,  // Invalid JSON was received
    InvalidRequest      = -32600,  // The JSON sent is not a valid Request object
    MethodNotFound      = -32601,  // The method does not exist / is not available
    InvalidParams       = -32602,  // Invalid method parameter(s)
    InternalError       = -32603,  // Internal JSON-RPC error
    // -32000 to -32099 — зарезервировано для реализации
    CallTimeout         = -32001,  // muRPC-specific: call did not receive response within timeout
    ConnectionLost      = -32002,  // muRPC-specific: connection lost during call
    RateLimitExceeded   = -32003,  // muRPC-specific: rate limit exceeded
};

} // namespace muRPC
