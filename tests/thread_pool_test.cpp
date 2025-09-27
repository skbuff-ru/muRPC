// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
#include <muRPC/thread_pool.hpp>
#include <iostream>
#include <chrono>
#include <vector>
#include <thread>
#include <cassert>

void test_basic_functionality() {
    std::cout << "Testing basic thread pool functionality...\n";
    
    muRPC::ThreadPool pool(4); // 4 threads
    
    // Submit some simple tasks
    std::vector<std::future<int>> results;
    for (int i = 0; i < 10; ++i) {
        results.emplace_back(pool.submit([i]() {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
            return i * i;
        }));
    }
    
    // Check results
    for (size_t i = 0; i < 10; ++i) {
        assert(results[i].get() == static_cast<int>(i * i));
    }
    
    std::cout << "Basic functionality test passed.\n";
}

void test_buffer_pool() {
    std::cout << "Testing buffer pool functionality...\n";
    
    muRPC::ThreadPool pool(2, 10, 5); // 2 threads, max 10 buffers, initial 5
    
    // Check initial state
    assert(pool.available_buffers() == 5);
    assert(pool.allocated_buffers() == 5);
    
    // Acquire some buffers
    std::vector<std::unique_ptr<char[]>> buffers;
    for (size_t i = 0; i < 5; ++i) {  // Start with 5 (all initial ones)
        auto buf = pool.acquire_buffer();
        assert(buf != nullptr);
        buffers.push_back(std::move(buf));
    }
    
    assert(pool.available_buffers() == 0);
    assert(pool.allocated_buffers() == 5);
    
    // Acquire more (should allocate new ones up to max)
    for (size_t i = 0; i < 3; ++i) {  // Add 3 more
        auto buf = pool.acquire_buffer();
        assert(buf != nullptr);
        buffers.push_back(std::move(buf));
    }
    
    assert(pool.allocated_buffers() == 8);
    assert(pool.available_buffers() == 0);
    
    // Try to acquire more buffers (should fail at max)
    auto extra_buf = pool.acquire_buffer();
    assert(extra_buf != nullptr); // Should still work as we're at max (8 out of 10 allocated)
    
    // Acquire one more - now we should be at max
    extra_buf = pool.acquire_buffer();
    assert(extra_buf != nullptr); // Still under max allocation count
    
    // Acquire one more - should fail now (11 allocations, max is 10)
    extra_buf = pool.acquire_buffer();
    assert(extra_buf == nullptr); // Should fail now (at max of 10 allocated)
    
    // Release 3 buffers back to the pool
    for (int i = 0; i < 3; ++i) {
        auto buf = std::move(buffers.back());
        buffers.pop_back();
        pool.release_buffer(std::move(buf));
    }
    
    // Now we should be able to acquire those 3 buffers again
    for (int i = 0; i < 3; ++i) {
        auto buf = pool.acquire_buffer();
        assert(buf != nullptr);  // Should succeed since we returned them to the pool
    }
    
    std::cout << "Buffer pool test passed.\n";
}

void test_memory_limiting() {
    std::cout << "Testing memory limiting...\n";
    
    muRPC::ThreadPool pool(2, 5, 2); // Max 5 buffers, initial 2
    
    // Verify initial state
    assert(pool.max_buffer_allocation() == 5);
    assert(pool.allocated_buffers() == 2);
    assert(pool.available_buffers() == 2);
    
    // Acquire up to max
    std::vector<std::unique_ptr<char[]>> buffers;
    for (size_t i = 0; i < 5; ++i) {
        auto buf = pool.acquire_buffer();
        assert(buf != nullptr);
        buffers.push_back(std::move(buf));
    }
    
    // Try to acquire more - should fail
    auto buf = pool.acquire_buffer();
    assert(buf == nullptr);
    
    std::cout << "Memory limiting test passed.\n";
}

void test_concurrent_access() {
    std::cout << "Testing concurrent access...\n";
    
    muRPC::ThreadPool pool(8); // 8 threads
    
    const int num_tasks = 50;
    std::vector<std::future<void>> futures;
    
    // Submit many tasks to test concurrent access to the pool
    for (int i = 0; i < num_tasks; ++i) {
        futures.emplace_back(pool.submit([i, &pool]() {
            // Each task acquires and releases a buffer
            auto buf = pool.acquire_buffer();
            if (buf) {
                // Simulate some work with the buffer
                for (size_t j = 0; j < 100; ++j) {
                    buf[j] = static_cast<char>(static_cast<size_t>(i) + j);
                }
                // Buffer is automatically released when it goes out of scope
            }
            
            // Also submit a nested task to test task submission from within a task
            if (i % 10 == 0) {
                auto nested_future = pool.submit([i]() {
                    std::this_thread::sleep_for(std::chrono::milliseconds(1));
                    return i * 2;
                });
                assert(nested_future.get() == i * 2);
            }
        }));
    }
    
    // Wait for all tasks to complete
    for (auto& future : futures) {
        future.wait();
    }
    
    std::cout << "Concurrent access test passed.\n";
}

int main() {
    std::cout << "Running thread pool tests...\n\n";
    
    test_basic_functionality();
    test_buffer_pool();
    test_memory_limiting();
    test_concurrent_access();
    
    std::cout << "\nAll tests passed!\n";
    
    return 0;
}