#!/bin/bash
# SPDX-License-Identifier: MIT
# SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru

set -e # Выход при ошибке

BUILD_DIR="build_coverage"
COVERAGE_DIR="${BUILD_DIR}/coverage"
LCOV_INFO="${COVERAGE_DIR}/coverage.info"
LCOV_INFO_FILTERED="${COVERAGE_DIR}/coverage_filtered.info"
HTML_OUTPUT_DIR="${COVERAGE_DIR}/html"

echo "=== Cleaning up previous coverage data ==="
rm -rf "$COVERAGE_DIR"
mkdir -p "$COVERAGE_DIR"

echo "=== Configuring CMake with coverage enabled ==="
cmake -B "$BUILD_DIR" -S . -DENABLE_COVERAGE=ON -DCMAKE_BUILD_TYPE=Debug

echo "=== Building project ==="
cmake --build "$BUILD_DIR" --parallel

echo "=== Running tests ==="
cd "$BUILD_DIR"
make test
cd ..

echo "=== Capturing coverage data (before filtering) ==="
# Собираем только данные из .gcda файлов (после выполнения тестов)
# Используем --ignore-errors mismatch и negative для обхода проблем с GCC 13
lcov --directory "$BUILD_DIR" --capture --output-file "$LCOV_INFO" \
     --rc branch_coverage=1 \
     --ignore-errors mismatch,negative

echo "=== Filtering coverage data (excluding tests, examples, etc.) ==="
# Теперь исключаем ненужные файлы
lcov --remove "$LCOV_INFO" \
     'boost/*' \
     'c++/*' \
     'x86_64-linux-gnu/*' \
     '*/external/*' \
     '*/x86_64-linux-gnu/*' \
     '*/12/*' \
     '*/tests/*' \
     --output-file "$LCOV_INFO_FILTERED" \
     --rc branch_coverage=1 \
     --ignore-errors mismatch,negative,unused

echo "=== Generating HTML report ==="
genhtml --output-directory "$HTML_OUTPUT_DIR" "$LCOV_INFO_FILTERED" \
        --rc genhtml_branch_coverage=1 \
        --ignore-errors mismatch,negative,unused

echo "=== Coverage report generated ==="
echo "Open $HTML_OUTPUT_DIR/index.html in your browser to view the report."
echo "Or run: xdg-open $HTML_OUTPUT_DIR/index.html (Linux)"
echo "         open $HTML_OUTPUT_DIR/index.html (macOS)"
echo "         start $HTML_OUTPUT_DIR/index.html (Windows with Git Bash)"
