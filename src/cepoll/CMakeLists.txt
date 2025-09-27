# SPDX-License-Identifier: MIT
# SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
cmake_minimum_required(VERSION 3.10)

# Set project name and language
project(CepollLibrary C)

# Set C standard
set(CMAKE_C_STANDARD 99)
set(CMAKE_C_STANDARD_REQUIRED ON)

# Set build type to Release by default
if(NOT CMAKE_BUILD_TYPE)
    set(CMAKE_BUILD_TYPE Release)
endif()

# Compiler flags
set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -D_GNU_SOURCE -Wall -Wextra -Wpedantic")
set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -Werror -Wundef -Wstrict-prototypes -Wconversion")

# Add debug flags for debug builds only
set(CMAKE_C_FLAGS_DEBUG "${CMAKE_C_FLAGS_DEBUG} -g")
set(CMAKE_C_FLAGS_RELEASE "${CMAKE_C_FLAGS_RELEASE} -O3")

# Enable coverage if parent project has it enabled
if(ENABLE_COVERAGE)
    message(STATUS "Cepoll: Coverage is enabled.")
    set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -fprofile-arcs -ftest-coverage")
    set(CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -fprofile-arcs -ftest-coverage -lgcov")
endif()

# Define source and header directories
set(SOURCES 
    src/cepoll.c
)

set(HEADERS 
    include/cepoll.h
)

# Create the static library
add_library(cepoll STATIC ${SOURCES} ${HEADERS})

# Set include directories for the library
target_include_directories(cepoll PUBLIC include)

# Link libraries
target_link_libraries(cepoll pthread rt m)

# Enable testing
include(CTest)

# Automatically discover and register all test executables in the tests directory
file(GLOB TEST_SOURCES "tests/*.c")

foreach(test_src ${TEST_SOURCES})
    # Extract the filename without extension to use as executable name
    get_filename_component(test_name ${test_src} NAME_WE)
    
    # Create the executable
    add_executable(${test_name} ${test_src})
    
    # Link with the cepoll library
    target_link_libraries(${test_name} cepoll)
    
    # Set include directories
    target_include_directories(${test_name} PRIVATE include)
    
    # Register the executable as a test with a longer timeout (300 seconds = 5 minutes)
    add_test(NAME cepoll_${test_name} COMMAND ${test_name})
    set_tests_properties(cepoll_${test_name} PROPERTIES TIMEOUT 300)
endforeach()

# Installation
install(TARGETS cepoll
        ARCHIVE DESTINATION lib)
        
install(FILES include/cepoll.h
        DESTINATION include)
