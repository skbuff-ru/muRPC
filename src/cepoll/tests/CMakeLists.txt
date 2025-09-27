# Test for ce_pool_stats API
# SPDX-License-Identifier: MIT
# SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
add_executable(test_stats_api test_stats_api.c)

# Link against cepoll library
target_link_libraries(test_stats_api cepoll)

# Set the appropriate include directories
target_include_directories(test_stats_api PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/../include
    ${CMAKE_CURRENT_SOURCE_DIR}/../../..
)

# Add pthread for cepoll dependencies
target_link_libraries(test_stats_api pthread)
