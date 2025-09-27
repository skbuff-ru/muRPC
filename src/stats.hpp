// src/stats.hpp
// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
#pragma once
#include <atomic>
#include <string>
#include <unordered_map>
#include <shared_mutex>
#include <set>
#include <chrono>
#include <mutex>
#include <string_view>

namespace muRPC {

struct ClientStats {
    std::atomic<size_t> rx_requests_count{0};
    std::atomic<size_t> rx_requests_bytes{0};
    std::atomic<size_t> rx_responses_count{0};
    std::atomic<size_t> rx_responses_bytes{0};
    std::atomic<size_t> rx_errors_count{0};
    std::atomic<size_t> rx_errors_bytes{0};
    std::atomic<size_t> rx_notifications_count{0};
    std::atomic<size_t> rx_notifications_bytes{0};

    std::atomic<size_t> tx_requests_count{0};
    std::atomic<size_t> tx_requests_bytes{0};
    std::atomic<size_t> tx_responses_count{0};
    std::atomic<size_t> tx_responses_bytes{0};
    std::atomic<size_t> tx_errors_count{0};
    std::atomic<size_t> tx_errors_bytes{0};
    std::atomic<size_t> tx_notifications_count{0};
    std::atomic<size_t> tx_notifications_bytes{0};

    // Запрещаем копирование (std::atomic нельзя копировать)
    ClientStats() = default;
    ClientStats(const ClientStats&) = delete;
    ClientStats& operator=(const ClientStats&) = delete;

    // Безопасный способ получить значения — через снапшот
    struct Snapshot {
        size_t rx_requests_count{0};
        size_t rx_requests_bytes{0};
        size_t rx_responses_count{0};
        size_t rx_responses_bytes{0};
        size_t rx_errors_count{0};
        size_t rx_errors_bytes{0};
        size_t rx_notifications_count{0};
        size_t rx_notifications_bytes{0};

        size_t tx_requests_count = 0;
        size_t tx_requests_bytes = 0;
        size_t tx_responses_count = 0;
        size_t tx_responses_bytes = 0;
        size_t tx_errors_count = 0;
        size_t tx_errors_bytes = 0;
        size_t tx_notifications_count = 0;
        size_t tx_notifications_bytes = 0;
    };

    Snapshot snapshot() const {
        return Snapshot{
            rx_requests_count.load(),
            rx_requests_bytes.load(),
            rx_responses_count.load(),
            rx_responses_bytes.load(),
            rx_errors_count.load(),
            rx_errors_bytes.load(),
            rx_notifications_count.load(),
            rx_notifications_bytes.load(),

            tx_requests_count.load(),
            tx_requests_bytes.load(),
            tx_responses_count.load(),
            tx_responses_bytes.load(),
            tx_errors_count.load(),
            tx_errors_bytes.load(),
            tx_notifications_count.load(),
            tx_notifications_bytes.load(),
        };
    }
};

class ClientStatsRegistry {
private:
    std::unordered_map<std::string, ClientStats> stats_;
    mutable std::shared_mutex mtx_;

    static constexpr std::string_view unregistered_client_str = "_unregistered_client_";

public:
    void increment_rx_requests_count(const std::string& client_id);
    void increment_rx_requests_bytes(const std::string& client_id, size_t bytes);
    void increment_rx_responses_count(const std::string& client_id);
    void increment_rx_responses_bytes(const std::string& client_id, size_t bytes);
    void increment_rx_errors_count(const std::string& client_id);
    void increment_rx_errors_bytes(const std::string& client_id, size_t bytes);
    void increment_rx_notifications_count(const std::string& client_id);
    void increment_rx_notifications_bytes(const std::string& client_id, size_t bytes);

    void increment_tx_requests_count(const std::string& client_id);
    void increment_tx_requests_bytes(const std::string& client_id, size_t bytes);
    void increment_tx_responses_count(const std::string& client_id);
    void increment_tx_responses_bytes(const std::string& client_id, size_t bytes);
    void increment_tx_errors_count(const std::string& client_id);
    void increment_tx_errors_bytes(const std::string& client_id, size_t bytes);
    void increment_tx_notifications_count(const std::string& client_id);
    void increment_tx_notifications_bytes(const std::string& client_id, size_t bytes);

    std::unordered_map<std::string, ClientStats::Snapshot> snapshot() const;
    void reset_client_stats(const std::string& client_id);
    void reset_all_stats();
};

inline ClientStatsRegistry& get_client_stats_registry() {
    static ClientStatsRegistry instance;
    return instance;
}

struct GlobalStats {
    std::atomic<size_t> current_connections{0};
    std::atomic<size_t> total_connected{0};
    std::atomic<size_t> total_disconnected{0};

    static void reset();
};

// Stats snapshot structure for RPC calls
struct StatsSnapshot {
    size_t current_connections = 0;
    size_t total_connected = 0;
    size_t total_disconnected = 0;

    static StatsSnapshot capture(const GlobalStats& gstats);
};

inline GlobalStats& get_global_stats() {
    static GlobalStats instance;
    return instance;
}

// API to get statistics via RPC call
inline StatsSnapshot get_stats_snapshot() {
    auto& gstats = get_global_stats();

    return StatsSnapshot::capture(gstats);
}

// === Реализация ClientStatsRegistry методов ===

// RX
inline void ClientStatsRegistry::increment_rx_requests_count(const std::string& client_id) {
    auto key = client_id.empty() ? std::string(unregistered_client_str) : client_id;
    std::unique_lock lock(mtx_);
    stats_[key].rx_requests_count.fetch_add(1);
}

inline void ClientStatsRegistry::increment_rx_requests_bytes(const std::string& client_id, size_t count) {
    auto key = client_id.empty() ? std::string(unregistered_client_str) : client_id;
    std::unique_lock lock(mtx_);
    stats_[key].rx_requests_bytes.fetch_add(count);
}

inline void ClientStatsRegistry::increment_rx_responses_count(const std::string& client_id) {
    auto key = client_id.empty() ? std::string(unregistered_client_str) : client_id;
    std::unique_lock lock(mtx_);
    stats_[key].rx_responses_count.fetch_add(1);
}

inline void ClientStatsRegistry::increment_rx_responses_bytes(const std::string& client_id, size_t count) {
    auto key = client_id.empty() ? std::string(unregistered_client_str) : client_id;
    std::unique_lock lock(mtx_);
    stats_[key].rx_responses_bytes.fetch_add(count);
}

inline void ClientStatsRegistry::increment_rx_errors_count(const std::string& client_id) {
    auto key = client_id.empty() ? std::string(unregistered_client_str) : client_id;
    std::unique_lock lock(mtx_);
    stats_[key].rx_errors_count.fetch_add(1);
}

inline void ClientStatsRegistry::increment_rx_errors_bytes(const std::string& client_id, size_t count) {
    auto key = client_id.empty() ? std::string(unregistered_client_str) : client_id;
    std::unique_lock lock(mtx_);
    stats_[key].rx_errors_bytes.fetch_add(count);
}

inline void ClientStatsRegistry::increment_rx_notifications_count(const std::string& client_id) {
    auto key = client_id.empty() ? std::string(unregistered_client_str) : client_id;
    std::unique_lock lock(mtx_);
    stats_[key].rx_notifications_count.fetch_add(1);
}

inline void ClientStatsRegistry::increment_rx_notifications_bytes(const std::string& client_id, size_t count) {
    auto key = client_id.empty() ? std::string(unregistered_client_str) : client_id;
    std::unique_lock lock(mtx_);
    stats_[key].rx_notifications_bytes.fetch_add(count);
}

// TX
inline void ClientStatsRegistry::increment_tx_requests_count(const std::string& client_id) {
    auto key = client_id.empty() ? std::string(unregistered_client_str) : client_id;
    std::unique_lock lock(mtx_);
    stats_[key].tx_requests_count.fetch_add(1);
}

inline void ClientStatsRegistry::increment_tx_requests_bytes(const std::string& client_id, size_t count) {
    auto key = client_id.empty() ? std::string(unregistered_client_str) : client_id;
    std::unique_lock lock(mtx_);
    stats_[key].tx_requests_bytes.fetch_add(count);
}

inline void ClientStatsRegistry::increment_tx_responses_count(const std::string& client_id) {
    auto key = client_id.empty() ? std::string(unregistered_client_str) : client_id;
    std::unique_lock lock(mtx_);
    stats_[key].tx_responses_count.fetch_add(1);
}

inline void ClientStatsRegistry::increment_tx_responses_bytes(const std::string& client_id, size_t count) {
    auto key = client_id.empty() ? std::string(unregistered_client_str) : client_id;
    std::unique_lock lock(mtx_);
    stats_[key].tx_responses_bytes.fetch_add(count);
}

inline void ClientStatsRegistry::increment_tx_errors_count(const std::string& client_id) {
    auto key = client_id.empty() ? std::string(unregistered_client_str) : client_id;
    std::unique_lock lock(mtx_);
    stats_[key].tx_errors_count.fetch_add(1);
}

inline void ClientStatsRegistry::increment_tx_errors_bytes(const std::string& client_id, size_t count) {
    auto key = client_id.empty() ? std::string(unregistered_client_str) : client_id;
    std::unique_lock lock(mtx_);
    stats_[key].tx_errors_bytes.fetch_add(count);
}

inline void ClientStatsRegistry::increment_tx_notifications_count(const std::string& client_id) {
    auto key = client_id.empty() ? std::string(unregistered_client_str) : client_id;
    std::unique_lock lock(mtx_);
    stats_[key].tx_notifications_count.fetch_add(1);
}

inline void ClientStatsRegistry::increment_tx_notifications_bytes(const std::string& client_id, size_t count) {
    auto key = client_id.empty() ? std::string(unregistered_client_str) : client_id;
    std::unique_lock lock(mtx_);
    stats_[key].tx_notifications_bytes.fetch_add(count);
}

inline std::unordered_map<std::string, ClientStats::Snapshot>
ClientStatsRegistry::snapshot() const {
    std::shared_lock lock(mtx_);
    std::unordered_map<std::string, ClientStats::Snapshot> result;
    for (const auto& [key, stats] : stats_) {
        result[key] = stats.snapshot();
    }
    return result;
}

inline void ClientStatsRegistry::reset_client_stats(const std::string& client_id) {
    if (client_id.empty()) return;
    std::unique_lock lock(mtx_);
    stats_.erase(client_id);
}

inline void ClientStatsRegistry::reset_all_stats() {
    GlobalStats::reset();
    std::unique_lock lock(mtx_);
    stats_.clear();
}

} // namespace muRPC
