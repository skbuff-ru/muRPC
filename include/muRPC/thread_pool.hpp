// include/muRPC/thread_pool.hpp
// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
#pragma once

#include <thread>
#include <mutex>
#include <condition_variable>
#include <queue>
#include <vector>
#include <functional>
#include <future>
#include <memory>
#include <atomic>
#include <stdexcept>
#include "../src/stats.hpp"

namespace muRPC {

// Preallocated buffer pool to manage memory usage
template<typename T, size_t BufferSize>
class BufferPool {
private:
    std::queue<std::unique_ptr<T[]>> buffers_;
    mutable std::mutex mtx_;
    std::atomic<size_t> allocated_count_{0};
    const size_t max_allocated_count_;
    const size_t initial_buffer_count_;

public:
    explicit BufferPool(size_t max_buffers = 100, size_t initial_buffers = 10)
        : max_allocated_count_(max_buffers), initial_buffer_count_(initial_buffers) {
        // Pre-allocate initial buffers
        for (size_t i = 0; i < initial_buffer_count_; ++i) {
            buffers_.push(std::make_unique<T[]>(BufferSize));
            allocated_count_++;
        }
    }

    std::unique_ptr<T[]> acquire() {
        std::lock_guard<std::mutex> lock(mtx_);
        if (!buffers_.empty()) {
            auto buffer = std::move(buffers_.front());
            buffers_.pop();
            return buffer;
        } else if (allocated_count_ < max_allocated_count_) {
            // Allocate new buffer if under limit
            allocated_count_++;
            return std::make_unique<T[]>(BufferSize);
        }
        // Return null if max allocation reached
        return nullptr;
    }

    void release(std::unique_ptr<T[]>&& buffer) {
        if (!buffer) return;
        
        std::lock_guard<std::mutex> lock(mtx_);
        if (buffers_.size() < max_allocated_count_) {
            buffers_.push(std::move(buffer));
        }
        // Otherwise, just let the buffer be destroyed
    }

    size_t available_count() const {
        std::lock_guard<std::mutex> lock(mtx_);
        return buffers_.size();
    }

    size_t allocated_count() const {
        return allocated_count_.load();
    }

    size_t max_allocation_count() const {
        return max_allocated_count_;
    }
};

class ThreadPool {
public:
    using Task = std::function<void()>;

private:
    std::vector<std::thread> workers_;
    std::queue<Task> tasks_;
    mutable std::mutex queue_mtx_;
    std::condition_variable condition_;
    std::atomic<bool> stop_{false};
    std::atomic<size_t> active_tasks_{0};

    // Memory limiting via buffer pool
    static constexpr size_t DEFAULT_BUFFER_SIZE = 4096; // 4KB default buffer size
    BufferPool<char, DEFAULT_BUFFER_SIZE> buffer_pool_;

public:
    explicit ThreadPool(size_t num_threads = std::thread::hardware_concurrency(),
                        size_t max_buffers = 100,
                        size_t initial_buffers = 10)
        : buffer_pool_(max_buffers, initial_buffers) {
        if (num_threads == 0) {
            num_threads = 1; // Ensure at least one thread
        }

        for (size_t i = 0; i < num_threads; ++i) {
            workers_.emplace_back([this] {
                while (true) {
                    Task task;
                    {
                        std::unique_lock<std::mutex> lock(queue_mtx_);
                        condition_.wait(lock, [this] { return stop_ || !tasks_.empty(); });
                        
                        if (stop_ && tasks_.empty()) {
                            return;
                        }
                        
                        task = std::move(tasks_.front());
                        tasks_.pop();
                        active_tasks_++;
                    }

                    task(); // Execute the task
                    
                    {
                        std::lock_guard<std::mutex> lock(queue_mtx_);
                        active_tasks_--;
                    }
                }
            });
        }
    }

    ~ThreadPool() {
        stop();
    }

    // Submit a function with arguments and return a future
    template<class F, class... Args>
    auto submit(F&& f, Args&&... args) 
        -> std::future<typename std::invoke_result<F, Args...>::type> {
        using return_type = typename std::invoke_result<F, Args...>::type;

        auto task = std::make_shared<std::packaged_task<return_type()>>(
            [f = std::forward<F>(f), capture_args = std::make_tuple(std::forward<Args>(args)...)]() mutable { return std::apply(f, capture_args); }
        );
        
        std::future<return_type> res = task->get_future();
        
        {
            std::unique_lock<std::mutex> lock(queue_mtx_);
            if (stop_) {
                throw std::runtime_error("Submit on stopped ThreadPool");
            }
            tasks_.emplace([task](){ (*task)(); });
        }
        
        condition_.notify_one();
        return res;
    }

    // Get a preallocated buffer from the pool
    std::unique_ptr<char[]> acquire_buffer() {
        return buffer_pool_.acquire();
    }

    // Return a buffer to the pool
    void release_buffer(std::unique_ptr<char[]>&& buffer) {
        buffer_pool_.release(std::move(buffer));
    }

    // Get buffer pool statistics
    size_t available_buffers() const {
        return buffer_pool_.available_count();
    }

    size_t allocated_buffers() const {
        return buffer_pool_.allocated_count();
    }

    size_t max_buffer_allocation() const {
        return buffer_pool_.max_allocation_count();
    }

    // Get thread pool statistics
    size_t active_task_count() const {
        return active_tasks_.load();
    }

    size_t pending_task_count() const {
        std::lock_guard<std::mutex> lock(queue_mtx_);
        return tasks_.size();
    }

    void stop() {
        {
            std::unique_lock<std::mutex> lock(queue_mtx_);
            if (stop_) return; // Already stopped
            stop_ = true;
        }
        
        condition_.notify_all();
        
        for (std::thread& worker : workers_) {
            if (worker.joinable()) {
                worker.join();
            }
        }
    }
};

} // namespace muRPC