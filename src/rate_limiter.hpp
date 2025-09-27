// src/rate_limiter.hpp
// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
#pragma once
#include <chrono>
#include <unordered_map>
#include <mutex>
#include <list>
#include <string>

namespace muRPC {

class RateLimiter {
private:
    struct ClientStats {
        std::list<std::chrono::steady_clock::time_point> request_times;
        size_t concurrent_requests = 0;
        mutable std::mutex mutex;
    };

    std::unordered_map<std::string, std::shared_ptr<ClientStats>> client_stats_;
    mutable std::mutex global_mutex_;
    uint32_t max_requests_per_second_;
    size_t max_concurrent_requests_;

public:
    explicit RateLimiter(uint32_t max_requests_per_second, size_t max_concurrent_requests)
        : max_requests_per_second_(max_requests_per_second)
        , max_concurrent_requests_(max_concurrent_requests) {}

    // Check if a request should be allowed based on request rate
    bool is_allowed(const std::string& client_id) {
        // If rate limiting is disabled (max_requests_per_second_ == 0), allow all requests
        if (max_requests_per_second_ == 0) {
            return true;
        }
        
        auto now = std::chrono::steady_clock::now();
        auto duration = std::chrono::seconds(1); // 1 second window

        std::lock_guard<std::mutex> global_lock(global_mutex_);
        
        auto client_it = client_stats_.find(client_id);
        if (client_it == client_stats_.end()) {
            // Create new client stats if it doesn't exist
            client_stats_[client_id] = std::make_shared<ClientStats>();
            client_it = client_stats_.find(client_id);
        }

        std::lock_guard<std::mutex> lock(client_it->second->mutex);

        // Clean up old requests outside the time window
        while (!client_it->second->request_times.empty()) {
            auto front_time = client_it->second->request_times.front();
            if (now - front_time >= duration) {
                client_it->second->request_times.pop_front();
            } else {
                break; // The rest are within the window
            }
        }

        // Add current request
        client_it->second->request_times.push_back(now);

        // Check if rate limit is exceeded
        return client_it->second->request_times.size() <= max_requests_per_second_;
    }

    // Check if a request should be allowed based on concurrent request limit
    bool can_start_request(const std::string& client_id) {
        // If concurrent request limiting is disabled (max_concurrent_requests_ == 0), allow all requests
        if (max_concurrent_requests_ == 0) {
            return true;
        }
        
        std::lock_guard<std::mutex> global_lock(global_mutex_);
        
        auto client_it = client_stats_.find(client_id);
        if (client_it == client_stats_.end()) {
            // Create new client stats if it doesn't exist
            client_stats_[client_id] = std::make_shared<ClientStats>();
            client_it = client_stats_.find(client_id);
        }

        std::lock_guard<std::mutex> lock(client_it->second->mutex);

        // Check if concurrent request limit is exceeded
        if (client_it->second->concurrent_requests >= max_concurrent_requests_) {
            return false;
        }

        // Increment concurrent request counter
        client_it->second->concurrent_requests++;
        return true;
    }

    // Mark a request as completed
    void request_completed(const std::string& client_id) {
        std::lock_guard<std::mutex> global_lock(global_mutex_);
        
        auto client_it = client_stats_.find(client_id);
        if (client_it != client_stats_.end()) {
            std::lock_guard<std::mutex> lock(client_it->second->mutex);
            if (client_it->second->concurrent_requests > 0) {
                client_it->second->concurrent_requests--;
            }
        }
    }
};

} // namespace muRPC