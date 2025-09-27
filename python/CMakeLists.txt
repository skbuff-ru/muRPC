# CMakeLists.txt for Python tests
# SPDX-License-Identifier: MIT
# SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru

# Find Python interpreter
find_package(Python3 REQUIRED COMPONENTS Interpreter)

# Define Python test files
set(PYTHON_TEST_FILES
    ${CMAKE_CURRENT_SOURCE_DIR}/test_client.py
    ${CMAKE_CURRENT_SOURCE_DIR}/example_client.py
    ${CMAKE_CURRENT_SOURCE_DIR}/perf_test.py
)

# Add example client as a test (requires server to be running)
add_test(
    NAME python_example_client
    COMMAND ${CMAKE_CURRENT_SOURCE_DIR}/../scripts/run_python_client_example.sh
    WORKING_DIRECTORY ${CMAKE_CURRENT_BINARY_DIR}
)

# Add the existing Python client test (requires server to be running)
# NOTE: This is kept for compatibility with existing workflow
add_test(
    NAME python_client_test_legacy
    COMMAND ${CMAKE_CURRENT_SOURCE_DIR}/../scripts/run_python_client_test.sh
    WORKING_DIRECTORY ${CMAKE_CURRENT_BINARY_DIR}
)

# Add Python performance test (requires server to be running)
# NOTE: This is kept for compatibility with existing workflow
add_test(
    NAME python_perf_test_legacy
    COMMAND ${CMAKE_CURRENT_SOURCE_DIR}/../scripts/run_python_perf_test.sh
    WORKING_DIRECTORY ${CMAKE_CURRENT_BINARY_DIR}
)

# Set test properties for Python tests that require a server
set_tests_properties(python_example_client python_client_test_legacy python_perf_test_legacy
    PROPERTIES
        TIMEOUT 120
        LABELS "python;integration"
)

# Custom target to run all Python tests
add_custom_target(run_python_tests
    COMMAND ${CMAKE_CTEST_COMMAND} -R "python_"
    WORKING_DIRECTORY ${CMAKE_BINARY_DIR}
    COMMENT "Running all Python tests..."
)