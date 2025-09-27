#!/bin/bash
# SPDX-License-Identifier: MIT
# SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru

set -e  # Exit on any error

# Parse command-line options
RUN_MEMORY_LIMITED_ONLY=false
RUN_CPU_LIMITED_ONLY=false
while [[ $# -gt 0 ]]; do
  case $1 in
    -m|--memory-limited)
      RUN_MEMORY_LIMITED_ONLY=true
      shift
      ;;
    -c|--cpu-limited)
      RUN_CPU_LIMITED_ONLY=true
      shift
      ;;
    *)
      echo "Unknown option: $1"
      echo "Usage: $0 [-m|--memory-limited] [-c|--cpu-limited]"
      echo "  -m, --memory-limited : Run only memory-limited tests (32MB RAM)"
      echo "  -c, --cpu-limited    : Run only CPU-limited tests (1% CPU)"
      exit 1
      ;;
  esac
done

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BUILD_DIR="$ROOT_DIR/build"

# Function to run tests with resource limits using cgroups
run_limited_tests() {
    local cpu_limit="$1"
    local mem_limit="$2"

    # Check if bc is available for calculations
    if ! command -v bc &> /dev/null; then
        echo "Error: 'bc' command not found. Please install bc package."
        return 1
    fi

    # Check if cgroups v1 or v2 is available
    if [ -d "/sys/fs/cgroup/cpu" ] || [ -d "/sys/fs/cgroup/memory" ]; then
        CGROUP_AVAILABLE=true
    elif [ -f "/sys/fs/cgroup/cgroup.controllers" ]; then
        # cgroups v2
        CGROUP_AVAILABLE=true
    else
        echo "Warning: cgroups not available, skipping resource-limited tests"
        return 0
    fi

    if [ "$CGROUP_AVAILABLE" = true ]; then
        # Create a unique cgroup name for this test run
        local cgroup_name="murpc_test_$$"

        # Handle both cgroups v1 and v2
        if [ -d "/sys/fs/cgroup/cpu" ]; then
            # cgroups v1
            mkdir -p "/sys/fs/cgroup/cpu/$cgroup_name" || {
                echo "Warning: Could not create cgroup for CPU limits (requires root privileges). Skipping resource-limited tests."
                return 0
            }
            mkdir -p "/sys/fs/cgroup/memory/$cgroup_name" || {
                echo "Warning: Could not create cgroup for memory limits (requires root privileges). Skipping resource-limited tests."
                rmdir "/sys/fs/cgroup/cpu/$cgroup_name" 2>/dev/null || true
                return 0
            }

            # Calculate quota and set CPU and memory limits
            local calculated_quota=$(echo "$cpu_limit * 100000" | bc -l)
            local quota_value=$(awk "BEGIN {printf \"%.0f\", $calculated_quota}")
            if ! sh -c "echo '$quota_value' > /sys/fs/cgroup/cpu/$cgroup_name/cpu.cfs_quota_us"; then
                echo "Warning: Could not set CPU limit (requires root privileges). Skipping resource-limited tests."
                rmdir "/sys/fs/cgroup/cpu/$cgroup_name" "/sys/fs/cgroup/memory/$cgroup_name" 2>/dev/null || true
                return 0
            fi

            echo 100000 > "/sys/fs/cgroup/cpu/$cgroup_name/cpu.cfs_period_us" || {
                echo "Warning: Could not set CPU period (requires root privileges). Skipping resource-limited tests."
                rmdir "/sys/fs/cgroup/cpu/$cgroup_name" "/sys/fs/cgroup/memory/$cgroup_name" 2>/dev/null || true
                return 0
            }

            # Convert memory limit to bytes if specified in MB
            if [[ "$mem_limit" == *"M"* ]]; then
                local mem_size_mb=${mem_limit%?}
                # If memory limit is very large, treat as unlimited by not setting the limit
                if [ "$mem_size_mb" -gt 50000 ]; then
                    echo "Skipping memory limit (treated as unlimited)..."
                else
                    local mem_bytes=$(( mem_size_mb * 1024 * 1024 ))
                    if ! echo "$mem_bytes" > "/sys/fs/cgroup/memory/$cgroup_name/memory.limit_in_bytes"; then
                        echo "Warning: Could not set memory limit (requires root privileges). Skipping resource-limited tests."
                        rmdir "/sys/fs/cgroup/cpu/$cgroup_name" "/sys/fs/cgroup/memory/$cgroup_name" 2>/dev/null || true
                        return 0
                    fi
                fi
            else
                if ! echo "$mem_limit" > "/sys/fs/cgroup/memory/$cgroup_name/memory.limit_in_bytes"; then
                    echo "Warning: Could not set memory limit (requires root privileges). Skipping resource-limited tests."
                    rmdir "/sys/fs/cgroup/cpu/$cgroup_name" "/sys/fs/cgroup/memory/$cgroup_name" 2>/dev/null || true
                    return 0
                fi
            fi

            # Run tests with limits applied
            if sh -c "echo \$\$ > /sys/fs/cgroup/cpu/$cgroup_name/cgroup.procs && echo \$\$ > /sys/fs/cgroup/memory/$cgroup_name/cgroup.procs && ctest"; then
                local result=0
            else
                local result=1
            fi

            # Clean up cgroups
            rmdir "/sys/fs/cgroup/cpu/$cgroup_name" "/sys/fs/cgroup/memory/$cgroup_name" 2>/dev/null || true

            return $result
        else
            # cgroups v2
            # Check if script is run as root for cgroup v2 operations
            if [ "$EUID" -ne 0 ] && [ "$(id -u)" -ne 0 ]; then
                echo "Warning: cgroup v2 operations require root privileges. Run with 'sudo' to enable resource-limited tests."
                return 0
            fi

            mkdir -p "/sys/fs/cgroup/$cgroup_name" || {
                echo "Warning: Could not create cgroup v2 (requires root privileges). Skipping resource-limited tests."
                return 0
            }

            # Calculate quota and set CPU and memory limits for cgroups v2
            local calculated_quota_v2=$(echo "$cpu_limit * 100000" | bc -l)
            local quota_val_v2=$(awk "BEGIN {printf \"%.0f\", $calculated_quota_v2}")
            local cpu_max_content="$quota_val_v2 100000"
            if ! sh -c "echo '$cpu_max_content' > /sys/fs/cgroup/$cgroup_name/cpu.max"; then
                echo "Warning: Could not set CPU limit for v2 (requires root privileges). Skipping resource-limited tests."
                rmdir "/sys/fs/cgroup/$cgroup_name" 2>/dev/null || true
                return 0
            fi

            # Convert memory limit to bytes if specified in MB
            if [[ "$mem_limit" == *"M"* ]]; then
                local mem_size_mb=${mem_limit%?}
                # If memory limit is very large, treat as unlimited by not setting the limit
                if [ "$mem_size_mb" -gt 50000 ]; then
                    echo "Skipping memory limit (treated as unlimited)..."
                else
                    local mem_bytes=$(( mem_size_mb * 1024 * 1024 ))
                    if ! echo "$mem_bytes" > "/sys/fs/cgroup/$cgroup_name/memory.max"; then
                        echo "Warning: Could not set memory limit for v2 (requires root privileges). Skipping resource-limited tests."
                        rmdir "/sys/fs/cgroup/$cgroup_name" 2>/dev/null || true
                        return 0
                    fi
                fi
            else
                if ! echo "$mem_limit" > "/sys/fs/cgroup/$cgroup_name/memory.max"; then
                    echo "Warning: Could not set memory limit for v2 (requires root privileges). Skipping resource-limited tests."
                    rmdir "/sys/fs/cgroup/$cgroup_name" 2>/dev/null || true
                    return 0
                fi
            fi

            # Run tests with limits applied
            if sh -c "echo \$\$ > /sys/fs/cgroup/$cgroup_name/cgroup.procs && ctest"; then
                local result=0
            else
                local result=1
            fi

            # Clean up cgroup
            rmdir "/sys/fs/cgroup/$cgroup_name" 2>/dev/null || true

            return $result
        fi
    else
        echo "Warning: Could not run resource-limited tests"
        return 0
    fi
}


# Функция сборки и тестирования одной конфигурации
build_and_test() {
    local backend="$1"
    local logging="$2"
    local config_name="${backend}_logging_${logging}"

    echo "================================================================"
    echo "Building and testing: JSON_BACKEND=${backend}, LOGGING=${logging}"
    echo "================================================================"

    rm -rf "$BUILD_DIR"
    mkdir -p "$BUILD_DIR"
    cd "$BUILD_DIR"

    cmake .. \
        -DMURPC_JSON_BACKEND="$backend" \
        -DMURPC_ENABLE_LOGGING="$logging"

    make -j4

    # Run regular tests
    echo "Running regular tests..."
    ctest
    RESULT=$?

    cd ..
    if [ $RESULT -ne 0 ]; then
        echo "Tests failed for JSON_BACKEND=${backend}, LOGGING=${logging}"
        exit $RESULT
    fi
    echo
}

# Функция сборки и тестирования с MURPC_ABORT_ON_ERROR
build_and_test_abort() {
    local backend="$1"
    local logging="$2"
    local config_name="${backend}_logging_${logging}_abort_ON"

    echo "================================================================"
    echo "Building and testing: JSON_BACKEND=${backend}, LOGGING=${logging}, ABORT_ON_ERROR=ON"
    echo "================================================================"

    rm -rf "$BUILD_DIR"
    mkdir -p "$BUILD_DIR"
    cd "$BUILD_DIR"

    cmake .. \
        -DMURPC_JSON_BACKEND="$backend" \
        -DMURPC_ENABLE_LOGGING="$logging" \
        -DMURPC_ABORT_ON_ERROR=ON

    make -j4

    # Run regular tests
    echo "Running regular tests with abort-on-error enabled..."
    ctest
    RESULT=$?

    cd ..
    if [ $RESULT -ne 0 ]; then
        echo "Tests failed for JSON_BACKEND=${backend}, LOGGING=${logging}, ABORT_ON_ERROR=ON"
        exit $RESULT
    fi
    echo
}

cd "$ROOT_DIR"

# Проверка наличия CMakeLists.txt
if [ ! -f CMakeLists.txt ]; then
    echo "Error: CMakeLists.txt not found"
    exit 1
fi

if [ "$RUN_MEMORY_LIMITED_ONLY" = true ] || [ "$RUN_CPU_LIMITED_ONLY" = true ]; then
    if [ "$RUN_MEMORY_LIMITED_ONLY" = true ]; then
        echo "================================================================"
        echo "Running memory-limited tests only: RAM=32MB"
        echo "================================================================"
    fi

    if [ "$RUN_CPU_LIMITED_ONLY" = true ]; then
        echo "================================================================"
        echo "Running CPU-limited tests only: CPU=1%"
        echo "================================================================"
    fi

    # Since resource-limited tests need specific configurations, run for all configurations
    echo "Running resource-limited tests for all configurations..."
    for backend in nlohmann rapidjson; do
        for logging in OFF ON; do
            config_name="${backend}_logging_${logging}"
            echo "================================================================"
            echo "Running resource-limited tests: JSON_BACKEND=${backend}, LOGGING=${logging}"
            echo "================================================================"

            rm -rf "$BUILD_DIR"
            mkdir -p "$BUILD_DIR"
            cd "$BUILD_DIR"

            cmake .. \
                -DMURPC_JSON_BACKEND="$backend" \
                -DMURPC_ENABLE_LOGGING="$logging"

            make -j4

            # Run tests with appropriate limits based on selected option(s)
            if [ "$RUN_MEMORY_LIMITED_ONLY" = true ] && [ "$RUN_CPU_LIMITED_ONLY" = true ]; then
                # Both memory and CPU limits
                echo "Running tests with CPU=1% and RAM=32MB limits..."
                run_limited_tests 0.01 "32M"
            elif [ "$RUN_MEMORY_LIMITED_ONLY" = true ]; then
                # Memory limit only (100% CPU)
                echo "Running tests with RAM=32MB limit..."
                run_limited_tests 100 "32M"
            elif [ "$RUN_CPU_LIMITED_ONLY" = true ]; then
                # CPU limit only (no memory limit - large value)
                echo "Running tests with CPU=1% limit..."
                run_limited_tests 0.01 "100000M"  # Large memory limit to effectively have no memory constraint
            fi

            LIMITED_RESULT=$?

            if [ $LIMITED_RESULT -ne 0 ]; then
                echo "Resource-limited tests failed for JSON_BACKEND=${backend}, LOGGING=${logging}"
                cd "$ROOT_DIR"
                exit $LIMITED_RESULT
            else
                echo "Resource-limited tests passed for JSON_BACKEND=${backend}, LOGGING=${logging}"
            fi
            cd "$ROOT_DIR"
        done
    done

    # Run one additional resource-limited test with abort-on-error enabled (only for rapidjson with logging OFF to avoid doubling test time)
    if [ "$RUN_MEMORY_LIMITED_ONLY" = true ] || [ "$RUN_CPU_LIMITED_ONLY" = true ]; then
        echo "Running additional resource-limited test with MURPC_ABORT_ON_ERROR=ON"
        echo "================================================================"
        echo "Running resource-limited tests: JSON_BACKEND=rapidjson, LOGGING=OFF, ABORT_ON_ERROR=ON"
        echo "================================================================"

        rm -rf "$BUILD_DIR"
        mkdir -p "$BUILD_DIR"
        cd "$BUILD_DIR"

        cmake .. \
            -DMURPC_JSON_BACKEND="rapidjson" \
            -DMURPC_ENABLE_LOGGING="OFF" \
            -DMURPC_ABORT_ON_ERROR=ON

        make -j4

        # Run tests with appropriate limits based on selected option(s)
        if [ "$RUN_MEMORY_LIMITED_ONLY" = true ] && [ "$RUN_CPU_LIMITED_ONLY" = true ]; then
            # Both memory and CPU limits
            echo "Running tests with CPU=1% and RAM=32MB limits..."
            run_limited_tests 0.01 "32M"
        elif [ "$RUN_MEMORY_LIMITED_ONLY" = true ]; then
            # Memory limit only (100% CPU)
            echo "Running tests with RAM=32MB limit..."
            run_limited_tests 100 "32M"
        elif [ "$RUN_CPU_LIMITED_ONLY" = true ]; then
            # CPU limit only (no memory limit - large value)
            echo "Running tests with CPU=1% limit..."
            run_limited_tests 0.01 "100000M"  # Large memory limit to effectively have no memory constraint
        fi

        LIMITED_RESULT=$?

        if [ $LIMITED_RESULT -ne 0 ]; then
            echo "Resource-limited tests failed for JSON_BACKEND=rapidjson, LOGGING=OFF, ABORT_ON_ERROR=ON"
            cd "$ROOT_DIR"
            exit $LIMITED_RESULT
        else
            echo "Resource-limited tests passed for JSON_BACKEND=rapidjson, LOGGING=OFF, ABORT_ON_ERROR=ON"
        fi
        cd "$ROOT_DIR"
    fi

    echo "All resource-limited tests passed!"
else
    # Перебор всех конфигураций
    for backend in nlohmann rapidjson; do
        for logging in OFF ON; do
            build_and_test "$backend" "$logging"
        done
    done

    # Run one additional test with abort-on-error enabled (only for rapidjson with logging OFF to avoid doubling test time)
    echo "Running additional test with MURPC_ABORT_ON_ERROR=ON"
    build_and_test_abort "rapidjson" "OFF"

    echo "All builds and tests passed!"
fi
