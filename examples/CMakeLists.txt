# CMakeLists.txt for examples directory
# SPDX-License-Identifier: MIT
# SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru

# Example server executable
add_executable(muRPC-server server.cpp)
target_link_libraries(muRPC-server PRIVATE muRPC cepoll)
target_include_directories(muRPC-server PRIVATE ${CMAKE_SOURCE_DIR}/src/cepoll/include)

# Server with echo method for keepalive race condition test (compiled with echo method enabled)
add_executable(muRPC-server-test server.cpp)
target_link_libraries(muRPC-server-test PRIVATE muRPC cepoll)
target_include_directories(muRPC-server-test PRIVATE ${CMAKE_SOURCE_DIR}/src/cepoll/include)
target_compile_definitions(muRPC-server-test PRIVATE MURPC_WITH_ECHO_METHOD=1)

# Install the example server
install(TARGETS muRPC-server muRPC-server-test
    RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR}
)

# Install the example configuration file
install(FILES server.json
    DESTINATION ${CMAKE_INSTALL_SYSCONFDIR}/murpc
)

add_subdirectory(gpu_demo)
