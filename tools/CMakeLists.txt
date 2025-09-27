# CMakeLists.txt for mu_busctl
# SPDX-License-Identifier: MIT
# SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
cmake_minimum_required(VERSION 3.14)
project(mu_busctl LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

find_package(muRPC QUIET)

if(NOT TARGET muRPC)
    message(FATAL_ERROR "muRPC library not found. Please install or add as subdirectory.")
endif()

add_executable(mu_busctl mu_busctl.cpp)
target_link_libraries(mu_busctl PRIVATE muRPC)

# Install the tool
install(TARGETS mu_busctl
    RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR}
)

enable_testing()
add_test(NAME mu_busctl COMMAND mu_busctl)
