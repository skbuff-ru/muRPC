# CMakeLists.txt for tests directory
# SPDX-License-Identifier: MIT
# SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru

# Test executables
add_executable(perf_test perf_test.cpp)
target_link_libraries(perf_test PRIVATE muRPC)

add_executable(client_interop_test client_interop_test.cpp)
target_link_libraries(client_interop_test PRIVATE muRPC)

add_executable(client_interop_test2 client_interop_test2.cpp)
target_link_libraries(client_interop_test2 PRIVATE muRPC)

add_executable(client_interop_perf client_interop_perf.cpp)
target_link_libraries(client_interop_perf PRIVATE muRPC)

add_executable(sequence_simple_test sequence_simple_test.cpp)
target_link_libraries(sequence_simple_test PRIVATE muRPC)

add_executable(sequence_stress_test sequence_stress_test.cpp)
target_link_libraries(sequence_stress_test PRIVATE muRPC)

add_executable(mu_busctl_test mu_busctl_test.cpp)
target_link_libraries(mu_busctl_test PRIVATE muRPC)

add_executable(keepalive_test keepalive_test.cpp)
target_link_libraries(keepalive_test PRIVATE muRPC)

add_executable(delimiter_config_test delimiter_config_test.cpp)
target_link_libraries(delimiter_config_test PRIVATE muRPC)

add_executable(reconnect_same_client_id_test reconnect_same_client_id_test.cpp)
target_link_libraries(reconnect_same_client_id_test PRIVATE muRPC)

add_executable(logging_test logging_test.cpp)
target_link_libraries(logging_test PRIVATE muRPC)
target_include_directories(logging_test PRIVATE ..)

add_executable(logging_unit_test logging_unit_test.cpp)
target_link_libraries(logging_unit_test PRIVATE muRPC)
target_include_directories(logging_unit_test PRIVATE ..)

add_executable(rate_limit_test rate_limit_test.cpp)
target_link_libraries(rate_limit_test PRIVATE muRPC)

add_executable(statistic_test statistic_test.cpp)
target_link_libraries(statistic_test PRIVATE muRPC)

add_executable(thread_pool_test thread_pool_test.cpp)
target_link_libraries(thread_pool_test PRIVATE muRPC)

add_executable(keepalive_race_condition_test keepalive_race_condition_test.cpp)
target_link_libraries(keepalive_race_condition_test PRIVATE muRPC)

add_executable(keepalive_race_condition_intensive_test keepalive_race_condition_intensive_test.cpp)
target_link_libraries(keepalive_race_condition_intensive_test PRIVATE muRPC)

add_executable(registration_timeout_test registration_timeout_test.cpp)
target_link_libraries(registration_timeout_test PRIVATE muRPC)

add_executable(json_mixed_message_test json_mixed_message_test.cpp)
target_link_libraries(json_mixed_message_test PRIVATE muRPC)

add_executable(direct_json_fragmentation_test direct_json_fragmentation_test.cpp)
target_link_libraries(direct_json_fragmentation_test PRIVATE muRPC)

# Enable logging for this specific test if MURPC_ENABLE_LOGGING is ON
if(MURPC_ENABLE_LOGGING)
    target_compile_definitions(logging_unit_test PRIVATE MURPC_LOGGING)
endif()


# Test definitions (add the new test along with the existing client_interop_test)
add_test(NAME client_interop_test COMMAND client_interop_test)
add_test(NAME client_interop_test2 COMMAND client_interop_test2)
add_test(NAME client_interop_perf COMMAND client_interop_perf)
add_test(NAME sequence_simple_test COMMAND sequence_simple_test)
add_test(NAME sequence_stress_test COMMAND sequence_stress_test)
add_test(NAME mu_busctl_test COMMAND mu_busctl_test)
add_test(NAME keepalive_test COMMAND keepalive_test)
add_test(NAME delimiter_config_test COMMAND delimiter_config_test)
add_test(NAME reconnect_same_client_id_test COMMAND reconnect_same_client_id_test)

# Add the new logging tests
add_test(NAME logging_test COMMAND logging_test)
add_test(NAME logging_unit_test COMMAND logging_unit_test)
add_test(NAME rate_limit_test COMMAND rate_limit_test)
add_test(NAME thread_pool_test COMMAND thread_pool_test)
add_test(NAME keepalive_race_condition_test COMMAND keepalive_race_condition_test)
add_test(NAME registration_timeout_test COMMAND registration_timeout_test)

# Add intensive race condition test that requires a running server with echo method
add_test(
    NAME keepalive_race_condition_intensive_test_with_server
    COMMAND ${CMAKE_CURRENT_SOURCE_DIR}/../scripts/run_keepalive_race_condition_intensive_test.sh
    WORKING_DIRECTORY ${CMAKE_CURRENT_BINARY_DIR}
)

add_test(
    NAME test_stats.sh
    COMMAND ${CMAKE_CURRENT_SOURCE_DIR}/../tests/test_stats.sh
    WORKING_DIRECTORY ${CMAKE_CURRENT_BINARY_DIR}
)

# Add statistic test that requires a running server
add_test(
    NAME statistic_test_with_server
    COMMAND ${CMAKE_CURRENT_SOURCE_DIR}/../scripts/run_statistic_test.sh
    WORKING_DIRECTORY ${CMAKE_CURRENT_BINARY_DIR}
)

# Add performance test that requires a running server
add_test(
    NAME perf_test_with_server
    COMMAND ${CMAKE_CURRENT_SOURCE_DIR}/../scripts/run_perf_test.sh
    WORKING_DIRECTORY ${CMAKE_CURRENT_BINARY_DIR}
)

add_test(NAME json_mixed_message_test COMMAND json_mixed_message_test)
add_test(NAME direct_json_fragmentation_test COMMAND direct_json_fragmentation_test)
