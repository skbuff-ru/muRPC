# CMakeLists.txt for muRPC
# SPDX-License-Identifier: MIT
# SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru

cmake_minimum_required(VERSION 3.14)
project(muRPC VERSION 1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

option(ENABLE_COVERAGE "Enable coverage reporting" OFF)

if(ENABLE_COVERAGE)
    message(STATUS "Coverage is enabled.")
    set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -fprofile-arcs -ftest-coverage")
    set(CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -fprofile-arcs -ftest-coverage -lgcov")
    # Для Clang может потребоваться -fprofile-instr-generate -fcoverage-mapping и другая линковка
    # set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -fprofile-instr-generate -fcoverage-mapping")
    # set(CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -fprofile-instr-generate -fcoverage-mapping")
endif()

if(CMAKE_COMPILER_IS_GNUCXX OR CMAKE_CXX_COMPILER_ID MATCHES "Clang")
    # Apply these flags only to C++ compilation, not CUDA
    set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -Wall -Wextra -Wpedantic -Werror -Wundef -Wshadow -Wconversion -g")
    if(CMAKE_BUILD_TYPE STREQUAL "Debug")
        set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -O0")
    else()
        set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -O2")
    endif()
endif()

# Опции
option(MURPC_ENABLE_LOGGING "Enable compile-time logging" OFF)
option(MURPC_ENABLE_DEVEL_LOGGING "Enable development logging" OFF)
option(MURPC_ABORT_ON_ERROR "Abort on critical errors (useful for testing)" OFF)
option(CEPOLL_DEBUG "Enable cepoll debug logging" OFF)
set(MURPC_JSON_BACKEND "rapidjson" CACHE STRING "JSON backend: nlohmann or rapidjson")
set_property(CACHE MURPC_JSON_BACKEND PROPERTY STRINGS nlohmann rapidjson)

# Зависимости
# Add the external directory (containing the rapidjson, and nlohmann directories) to include path
set(EXTERNAL_DIR "${CMAKE_CURRENT_SOURCE_DIR}/external")
set(LOCAL_RAPIDJSON_DIR "${EXTERNAL_DIR}/rapidjson")
set(LOCAL_NLOHMANN_DIR "${EXTERNAL_DIR}/nlohmann")

# Initialize JSON libraries list (empty since both JSON libraries are header-only)
set(JSON_LIBS "")

# Include both directories
include_directories(${EXTERNAL_DIR})
include_directories(${LOCAL_BOOST_DIR})
include_directories(${LOCAL_RAPIDJSON_DIR})

find_package(Threads REQUIRED)

# Add the cepoll library (this adds the subdirectory and builds cepoll first)
add_subdirectory(src/cepoll)

# JSON backend
if(MURPC_JSON_BACKEND STREQUAL "nlohmann")
    # Use local nlohmann from external directory
    set(NLOHMANN_JSON_INCLUDE_DIR "${LOCAL_NLOHMANN_DIR}/single_include")
    message(STATUS "Using local nlohmann JSON in: ${NLOHMANN_JSON_INCLUDE_DIR}")
    set(JSON_IMPL_SRC impl/json_adapter_nlohmann.cpp)
    list(APPEND JSON_INCLUDE_DIRS ${NLOHMANN_JSON_INCLUDE_DIR})
    # nlohmann JSON is header-only, so no libraries to link

elseif(MURPC_JSON_BACKEND STREQUAL "rapidjson")
    # Use local rapidjson from external directory
    set(RAPIDJSON_INCLUDE_DIR "${LOCAL_RAPIDJSON_DIR}")
    message(STATUS "Using local RapidJSON in: ${RAPIDJSON_INCLUDE_DIR}")
    set(JSON_IMPL_SRC impl/json_adapter_rapidjson.cpp)
    list(APPEND JSON_INCLUDE_DIRS ${RAPIDJSON_INCLUDE_DIR})
    # rapidjson is header-only, so no libraries to link
    # Disable the deprecated-declarations warning for RapidJSON due to std::iterator usage
    set_source_files_properties(impl/json_adapter_rapidjson.cpp PROPERTIES
        COMPILE_OPTIONS "-Wno-deprecated-declarations")
    # Disable zero variadic macro arguments warning for cepoll.c
    set_source_files_properties(src/cepoll/src/cepoll.c PROPERTIES
        COMPILE_OPTIONS "-Wno-gnu-zero-variadic-macro-arguments")

else()
    message(FATAL_ERROR "Unsupported JSON backend: ${MURPC_JSON_BACKEND}. Use 'nlohmann' or 'rapidjson'.")
endif()

# === ИСТОЧНИКИ БИБЛИОТЕКИ ===
set(MURPC_SOURCES
    src/server_cepoll_impl.cpp
    src/client.cpp
    src/stats.cpp
    src/logger.cpp
    src/thread_pool.cpp
    ${JSON_IMPL_SRC}
)

set(MURPC_PUBLIC_HEADERS
    include/muRPC/server.hpp
    include/muRPC/client.hpp
    include/muRPC/json.hpp
)

# Create the library as a shared library by default
add_library(muRPC SHARED ${MURPC_SOURCES} ${MURPC_PUBLIC_HEADERS})

target_include_directories(muRPC
    PUBLIC
        $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
        $<INSTALL_INTERFACE:include>
        $<BUILD_INTERFACE:${EXTERNAL_DIR}>
        $<BUILD_INTERFACE:${LOCAL_BOOST_DIR}>
        $<BUILD_INTERFACE:${LOCAL_RAPIDJSON_DIR}>
        $<BUILD_INTERFACE:${LOCAL_NLOHMANN_DIR}/single_include>
    PRIVATE
        src
        ${JSON_INCLUDE_DIRS}
)

if(MURPC_ENABLE_LOGGING)
    target_compile_definitions(muRPC PRIVATE MURPC_LOGGING)
endif()

if(MURPC_ENABLE_DEVEL_LOGGING)
    target_compile_definitions(muRPC PRIVATE MURPC_DEVEL_LOGGING)
endif()

if(MURPC_ABORT_ON_ERROR)
    target_compile_definitions(muRPC PRIVATE MURPC_ABORT_ON_ERROR)
endif()

if(CEPOLL_DEBUG)
    target_compile_definitions(cepoll PRIVATE CEPOLL_DEBUG)
endif()

target_link_libraries(muRPC
    PRIVATE
        Threads::Threads
        "-Wl,--whole-archive" cepoll "-Wl,--no-whole-archive"
        ${JSON_LIBS}
)

# Enable testing and add subdirectories
include(CTest)
add_subdirectory(tests)
add_subdirectory(tools)
add_subdirectory(examples)
add_subdirectory(python)

# Add custom target to run all cepoll tests automatically
add_custom_target(run_cepoll_tests
    COMMAND ${CMAKE_CTEST_COMMAND} -R cepoll_
    WORKING_DIRECTORY ${CMAKE_BINARY_DIR}
    COMMENT "Running all cepoll tests..."
)

# Add custom target to run ALL tests (including cepoll)
add_custom_target(run_all_tests
    COMMAND ${CMAKE_CTEST_COMMAND} --verbose
    WORKING_DIRECTORY ${CMAKE_BINARY_DIR}
    COMMENT "Running all tests including cepoll tests..."
)

# Installation rules
include(GNUInstallDirs)

# Install the library
install(TARGETS muRPC
    LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR}
    ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR}
    RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR}
)

# Install header files
install(DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR}/include/muRPC
    DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}
    FILES_MATCHING PATTERN "*.hpp"
)

# Export targets for CMake package
install(TARGETS muRPC
    EXPORT muRPCTargets
    LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR}
    ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR}
)

# Export the targets
install(EXPORT muRPCTargets
    FILE muRPCTargets.cmake
    NAMESPACE muRPC::
    DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/muRPC
)

# Create package configuration
include(CMakePackageConfigHelpers)
configure_package_config_file(
    "${CMAKE_CURRENT_SOURCE_DIR}/cmake/muRPCConfig.cmake.in"
    "${CMAKE_CURRENT_BINARY_DIR}/muRPCConfig.cmake"
    INSTALL_DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/muRPC
)

install(FILES "${CMAKE_CURRENT_BINARY_DIR}/muRPCConfig.cmake"
    DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/muRPC
)

# Create and install pkg-config file
configure_file(
    "${CMAKE_CURRENT_SOURCE_DIR}/cmake/muRPC.pc.in"
    "${CMAKE_CURRENT_BINARY_DIR}/muRPC.pc"
    @ONLY
)
install(FILES "${CMAKE_CURRENT_BINARY_DIR}/muRPC.pc"
    DESTINATION ${CMAKE_INSTALL_LIBDIR}/pkgconfig
)

# Build and link tcmalloc statically from external directory
set(GPERFTOOLS_TARBALL "${CMAKE_CURRENT_SOURCE_DIR}/external/google-perftools_2.15.tar.gz")
set(GPERFTOOLS_SOURCE_DIR "${CMAKE_CURRENT_BINARY_DIR}/gperftools-src")
set(GPERFTOOLS_BUILD_DIR "${CMAKE_CURRENT_BINARY_DIR}/gperftools-build")
set(GPERFTOOLS_EXTRACTED_DIR "${GPERFTOOLS_SOURCE_DIR}/gperftools-gperftools-2.15")

# Extract gperftools from tarball if not already done
if(EXISTS ${GPERFTOOLS_TARBALL})
    # Check if directory exists and contains the expected content
    if(NOT EXISTS ${GPERFTOOLS_EXTRACTED_DIR}/src)
        message(STATUS "Extracting gperftools from ${GPERFTOOLS_TARBALL}")
        # Create a temporary directory for extraction
        file(MAKE_DIRECTORY ${GPERFTOOLS_SOURCE_DIR})
        # Extract the tarball
        execute_process(
            COMMAND ${CMAKE_COMMAND} -E tar xzf ${GPERFTOOLS_TARBALL}
            WORKING_DIRECTORY ${GPERFTOOLS_SOURCE_DIR}
        )
        # Verify extraction
        if(NOT EXISTS ${GPERFTOOLS_EXTRACTED_DIR}/src)
            message(FATAL_ERROR "gperftools extraction failed. Expected directory: ${GPERFTOOLS_EXTRACTED_DIR}")
        endif()
    endif()

    # Configure gperftools build options
    set(BUILD_TESTING OFF CACHE BOOL "" FORCE)
    set(BUILD_SHARED_LIBS OFF CACHE BOOL "" FORCE)
    set(BUILD_STATIC_LIBS ON CACHE BOOL "" FORCE)
    set(BUILD_CPU_PROFILER OFF CACHE BOOL "" FORCE)
    set(BUILD_HEAP_PROFILER OFF CACHE BOOL "" FORCE)
    set(BUILD_HEAP_CHECKER OFF CACHE BOOL "" FORCE)

    # Add gperftools as a subdirectory to build tcmalloc
    add_subdirectory(${GPERFTOOLS_EXTRACTED_DIR} ${GPERFTOOLS_BUILD_DIR})

    # Link tcmalloc statically using the proper target
    target_link_libraries(muRPC PRIVATE tcmalloc_minimal_static)
    target_compile_definitions(muRPC PRIVATE MURPC_TCMALLOC_ENABLED)
    message(STATUS "tcmalloc: enabled (linked statically from extracted gperftools)")
else()
    # Fallback to system tcmalloc if local one not found
    find_library(TCMALLOC_LIB NAMES tcmalloc_minimal tcmalloc)
    if(TCMALLOC_LIB)
        target_link_libraries(muRPC PRIVATE ${TCMALLOC_LIB})
        target_compile_definitions(muRPC PRIVATE MURPC_TCMALLOC_ENABLED)
        message(STATUS "tcmalloc: enabled (linked at compile time from system)")
    else()
        message(STATUS "tcmalloc: disabled (not found)")
    endif()
endif()
