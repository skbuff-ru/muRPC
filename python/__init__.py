# SPDX-License-Identifier: MIT
# SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
"""
muRPC Python Client Package
"""

from .murpc_client import MuRPCClient, JsonRpcException, create_client

__version__ = "1.0.0"
__author__ = "Maxim Uvarov"
__all__ = ["MuRPCClient", "JsonRpcException", "create_client"]
