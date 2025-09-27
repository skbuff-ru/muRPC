// src/server_cepoll_impl.cpp
// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
#include <muRPC/server.hpp>
#include "log.hpp"
#include "stats.hpp"
#include "logger.hpp"
#include "rate_limiter.hpp"
#include <unordered_map>
#include <shared_mutex>
#include <thread>
#include <iostream>
#include <cstdlib>

namespace {
    // Define a reasonable maximum message size to prevent length_error exceptions
    const size_t MAX_MESSAGE_SIZE = std::string{}.max_size() / 2;
}
#include <chrono>
#include <vector>
#include <algorithm>
#include <string>
#include <cstring>
#include <set>
#include <memory>
#include <functional>
#include <mutex>
#include <atomic>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <netinet/in.h>  // For inet_ntoa
#include <arpa/inet.h>   // For inet_ntoa
#include <unistd.h>
#include <fcntl.h>
#include <sys/types.h>
#include <sstream>
#include <map>

extern "C" {
#include <cepoll/include/cepoll.h>
}
#include <muRPC/json.hpp>
#include <muRPC/error_codes.hpp>
#include <unordered_set>
#include <muRPC/constants.hpp>
#include <condition_variable>

namespace muRPC {

// Structure to represent a client connection using cepoll
struct CepollClientSession {
    int fd;
    std::string client_id_str_;
    std::set<std::string> registered_methods_;
    std::set<std::string> subscriptions_;
    std::chrono::steady_clock::time_point last_activity_;
    std::chrono::steady_clock::time_point connection_time_;  // Time when client connected
    std::string message_delimiter_;
    std::string ip_address_;
    bool statistic_enabled_{false};
    bool registered_{false};  // Whether client has registered
    bool last_read_mode_{false};  // When we have error on send, but must finish reading all buffers

    CepollClientSession(int socket_fd, const std::string& message_delimiter, const std::string& ip_addr)
        : fd(socket_fd)
        , last_activity_(std::chrono::steady_clock::now())
        , connection_time_(std::chrono::steady_clock::now())
        , message_delimiter_(message_delimiter)
        , ip_address_(ip_addr)
        , registered_(false)
    {}
    
    void update_last_activity() { 
        last_activity_ = std::chrono::steady_clock::now(); 
    }
    
    std::chrono::steady_clock::time_point get_last_activity() const { 
        return last_activity_; 
    }
    
    void set_client_id(const std::string& id) { 
        client_id_str_ = id; 
    }
    
    const std::string& get_client_id() const { 
        return client_id_str_; 
    }
    
    void register_method(const std::string& method) { 
        registered_methods_.insert(method); 
    }
    
    void subscribe_event(const std::string& event) { 
        subscriptions_.insert(event); 
    }
    
    void unsubscribe_event(const std::string& event) { 
        subscriptions_.erase(event); 
    }
    
    const std::set<std::string>& get_registered_methods() const { 
        return registered_methods_; 
    }
    
    const std::set<std::string>& get_subscriptions() const { 
        return subscriptions_; 
    }

    bool statistic_enabled() const {
        return statistic_enabled_;
    }

    void set_statistic_enabled(bool en) {
        statistic_enabled_ = en;
    }
};

struct PendingForwardInfo {
    std::weak_ptr<CepollClientSession> requester;
    std::string method;
    PendingForwardInfo(std::shared_ptr<CepollClientSession> req, std::string m)
        : requester(req), method(std::move(m)) {}
};

struct Server::Impl {
    const std::string host_;
    const uint16_t port_;
    const unsigned int thread_count_;
    const uint32_t keepalive_timeout_ms_;
    const uint32_t registration_timeout_ms_;
    const size_t max_message_size_;
    const std::string message_delimiter_;  // Customizable message delimiter
    // Rate limiting configuration
    const uint32_t max_requests_per_second_;  // Max requests per second per client
    const size_t max_concurrent_requests_;    // Max concurrent requests per client
    
    // CPU affinity configuration
    std::vector<int> cpu_core_list_;
    
    std::unique_ptr<RateLimiter> rate_limiter_;
    
    ce_pool_t* ce_pool_;
    std::thread server_thread_;
    std::atomic<bool> running_{false};
    
    // Synchronization for worker thread initialization and shutdown
    std::atomic<bool> worker_threads_initialized_{false};

    // Synchronization for server startup success/failure
    std::atomic<bool> startup_success_{false};
    std::atomic<bool> startup_in_progress_{false};

    // Mutex and condition variable for startup synchronization
    std::mutex startup_mutex_;
    std::condition_variable startup_cv_;

    // Mutex for safe access during initialization and destruction
    std::mutex cleanup_mutex_;
    
    // Static reference to the instance for callbacks with NULL user_data
    // Using a global static variable instead of a class static member
    
    // Методы, зарегистрированные сервером
    std::unordered_map<std::string, MethodHandler> method_registry_;
    mutable std::shared_mutex method_mtx_;
    
    // Для отслеживания подключений
    std::unordered_map<int, std::shared_ptr<CepollClientSession>> client_sessions_;
    // Реестры для шины сообщений
    std::unordered_map<std::string, std::weak_ptr<CepollClientSession>> client_registry_;
    std::unordered_map<std::string, std::weak_ptr<CepollClientSession>> method_owner_;
    std::unordered_map<std::string, std::vector<std::weak_ptr<CepollClientSession>>> event_subscriptions_;
    mutable std::shared_mutex client_mtx_;

    // Pending callbacks для межклиентских вызовов
    std::unordered_map<std::string, PendingForwardInfo> pending_callbacks_;
    mutable std::shared_mutex pending_mtx_;

    // Keepalive thread
    std::thread keepalive_thread_;

    Impl(uint16_t port,
	 const std::string& host,
	 unsigned int thread_count,
	 uint32_t keepalive_timeout_ms,
	 uint32_t registration_timeout_ms,
	 size_t max_message_size,
	 const std::string& message_delimiter,
	 uint32_t max_requests_per_second,
	 size_t max_concurrent_requests,
	 bool logging_enabled,
	 muRPC::LogLevel logging_level,
	 const std::string& log_file,
	 const std::vector<int>& cpu_core_list)
        : host_(host),
          port_(port),
          thread_count_(thread_count),
          keepalive_timeout_ms_(keepalive_timeout_ms),
          registration_timeout_ms_(registration_timeout_ms),
          max_message_size_(max_message_size),
          message_delimiter_(message_delimiter),
          max_requests_per_second_(max_requests_per_second),
          max_concurrent_requests_(max_concurrent_requests),
          cpu_core_list_(cpu_core_list)
    {
        // Configure logging
#ifdef MURPC_LOGGING
        muRPC::Logger::instance().set_enabled(logging_enabled);
        muRPC::Logger::instance().set_level(logging_level);
        if (!log_file.empty()) {
            muRPC::Logger::instance().set_output_file(log_file);
        }
        LOG_INFO("Logging initialized: enabled=" + std::to_string(logging_enabled) +
                 ", level=" + log_level_to_string(logging_level) +
                 ", file=" + (log_file.empty() ? "stdout" : log_file));
#else
        if (logging_enabled) {
            std::cout << "WARNING: Logging is configured but MURPC_LOGGING is not enabled at compile time\n";
        }
        // Suppress unused parameter warnings when MURPC_LOGGING is disabled
        (void)logging_level;
        (void)log_file;
#endif

        LOG_INFO("[muRPC] Starting server with configuration:");
        LOG_INFO("  host: " + host_);
        LOG_INFO("  port: " + std::to_string(port_));
        LOG_INFO("  thread_count: " + std::to_string(thread_count_));
        LOG_INFO("  keepalive_timeout_ms: " + std::to_string(keepalive_timeout_ms_));
        LOG_INFO("  registration_timeout_ms: " + std::to_string(registration_timeout_ms_));
        LOG_INFO("  max_message_size: " + std::to_string(max_message_size_));
        LOG_INFO("  max_requests_per_second: " + std::to_string(max_requests_per_second_));
        LOG_INFO("  max_concurrent_requests: " + std::to_string(max_concurrent_requests_));
#ifdef MURPC_TCMALLOC_ENABLED
        LOG_INFO("  tcmalloc: enabled (library-wide)");
#else
        LOG_INFO("  tcmalloc: disabled");
#endif

        // Initialize rate limiter
        rate_limiter_ = std::make_unique<RateLimiter>(max_requests_per_second_, max_concurrent_requests_);
    }

    ~Impl() {
        stop_impl();
    }

    void stop_impl() {
        // Use mutex to ensure thread-safe access during cleanup
        std::lock_guard<std::mutex> lock(cleanup_mutex_);

        if (!running_.load()) return;
        running_ = false;

        // First, signal the pool to stop - this interrupts the event loop
        if (ce_pool_) {
            ce_pool_stop(ce_pool_);
        }

        // Update the worker thread status before joining threads
        worker_threads_initialized_ = false;

        // Give a brief moment for the stop signal to propagate
        std::this_thread::sleep_for(std::chrono::milliseconds(20));

        // Join the server thread that runs the event loop (this should return after ce_pool_stop is called)
        if (server_thread_.joinable()) {
            try {
                server_thread_.join();
            } catch (...) {
                // Handle any exception during thread joining
            }
        }

        // Join the keepalive thread before destroying the pool
        if (keepalive_thread_.joinable()) {
            keepalive_thread_.join();
        }

        // Finally, destroy the pool after threads have stopped
        if (ce_pool_) {
            int ret = ce_pool_destroy(ce_pool_);
            if (ret != 0) {
                LOG_ERROR("ce_pool_destroy failed with error code: " << ret);
            }
            ce_pool_ = nullptr;
        }
    }

    void notify_event(const std::string& event_name, const Json& params) {
        Json notification = Json::object();
        notification.set("jsonrpc", "2.0");
        notification.set("method", event_name);
        notification.set("params", params);
        
        std::shared_lock lock(client_mtx_);
        auto it = event_subscriptions_.find(event_name);
        if (it == event_subscriptions_.end()) return;
        
        std::vector<std::shared_ptr<CepollClientSession>> live_sessions;
        for (const auto& wp : it->second) {
            if (auto sp = wp.lock()) {
                // Only include registered clients in the notification
                if (sp->registered_) {
                    live_sessions.push_back(sp);
                }
            }
        }
        lock.unlock();
        
        std::string json_str = serialize_json(notification);

        // Check if the combined string size would exceed reasonable limits
        // This prevents std::length_error exceptions when appending the delimiter
        if (json_str.size() > ::MAX_MESSAGE_SIZE || message_delimiter_.size() > ::MAX_MESSAGE_SIZE - json_str.size()) {
            LOG_WARN("Notification message with delimiter would be too large, dropping message");
            return; // Drop the message to prevent length_error exception
        }

        std::string msg;
        try {
            // Pre-allocate the string with the final size to avoid reallocation issues
            msg.reserve(json_str.size() + message_delimiter_.size());
            msg.append(json_str);
            msg.append(message_delimiter_);
        } catch (const std::length_error& e) {
            LOG_WARN("Failed to create notification string: " << e.what() << ", dropping large message");
            return; // Drop the message to prevent length_error exception
        }
        
        auto& client_stats = muRPC::get_client_stats_registry();

        for (auto& session : live_sessions) {
            if (session->statistic_enabled()) {
                client_stats.increment_rx_notifications_count(session->get_client_id());
                client_stats.increment_rx_notifications_bytes(session->get_client_id(), msg.length());
            }
            if (session->registered_)
                send_to_client(session, msg);
        }
    }

    int send_to_client(std::shared_ptr<CepollClientSession>& session, const std::string& msg) {
        if (session->last_read_mode_) return -2;

        const int fd = session->fd;
        LOG_DEBUG("Attempting to send message to client fd=" << fd << ", length " << msg.length() << ": " << msg);

        if (!ce_pool_) {
            LOG_ERROR("ce_pool_ is null, cannot send message to fd=" << fd);
            return -1;
        }

        int result = ce_pool_send_str(ce_pool_, fd, msg.c_str());
        if (result < 0) {
            LOG_WARN("Error occurred sending to fd=" << fd << ", marking client for removal");
            session->last_read_mode_ = true;
            ce_pool_remove_connection(ce_pool_, fd);
            return -1;
        }

        LOG_DEBUG("Successfully queued message for async send to fd=" << fd);
        return 0;
    }

    Json handle_request(const Json& request, const std::shared_ptr<CepollClientSession>& session,
                        const std::string& method, std::string& client_id)
    {
        session->update_last_activity();

        // Check if this is a regular RPC call that should be rate limited
        // Skip rate limiting for system methods (both RPC_CALL_PREFIX.* and internal system methods)
        bool is_regular_call = request.contains("method") && request["method"].is_string();
        
        if (is_regular_call) {
            // Check if it's a user method (not starting with RPC_CALL_PREFIX) and not a system method
            // System method names are constructed as RPC_CALL_PREFIX + specific name
            std::string register_client = std::string(RPC_CALL_PREFIX) + "registerClient";
            std::string register_method = std::string(RPC_CALL_PREFIX) + "registerMethod";
            std::string subscribe = std::string(RPC_CALL_PREFIX) + "subscribe";
            std::string unsubscribe = std::string(RPC_CALL_PREFIX) + "unsubscribe";
            std::string keepalive = std::string(RPC_CALL_PREFIX) + "keepAlive";
            std::string get_clients = std::string(RPC_CALL_PREFIX) + "getClients";
            std::string get_client_methods = std::string(RPC_CALL_PREFIX) + "getClientMethods";
            std::string get_client_subscriptions = std::string(RPC_CALL_PREFIX) + "getClientSubscriptions";
            std::string set_server_stats = std::string(RPC_CALL_PREFIX) + "setServerStats";

            bool is_system_method = (method.find(RPC_CALL_PREFIX) == 0) ||
                                   (method == register_client) ||
                                   (method == register_method) ||
                                   (method == subscribe) ||
                                   (method == unsubscribe) ||
                                   (method == keepalive) ||
                                   (method == get_clients) ||
                                   (method == get_client_methods) ||
                                   (method == get_client_subscriptions) ||
                                   (method == set_server_stats);

            if (!is_system_method) {
                if (!client_id.empty()) {
                    // Check rate limits before processing the request
                    if (!rate_limiter_->is_allowed(client_id)) {
                        Json id = request.contains("id") ? request["id"] : Json(nullptr);
                        return build_error(id, JsonRpcErrorCode::RateLimitExceeded, "Rate limit exceeded - too many requests per second");
                    }
                    
                    // Check concurrent request limit before processing
                    if (!rate_limiter_->can_start_request(client_id)) {
                        Json id = request.contains("id") ? request["id"] : Json(nullptr);
                        return build_error(id, JsonRpcErrorCode::RateLimitExceeded, "Rate limit exceeded - too many concurrent requests");
                    }
                    
                    // Mark request as completed after processing
                    // We use RAII to handle the completion even if exceptions occur
                    struct RequestTracker {
                        std::string client_id;
                        RateLimiter* rate_limiter;
                        
                        RequestTracker(const std::string& id, RateLimiter* rl) : client_id(id), rate_limiter(rl) {}
                        ~RequestTracker() { 
                            if (!client_id.empty() && rate_limiter) {
                                rate_limiter->request_completed(client_id);
                            }
                        }
                    } tracker(client_id, rate_limiter_.get());
                }
            }
        }

        // === Обработка ОТВЕТА от клиента (result/error без method) ===
        if (request.contains("id") && (request.contains("result") || request.contains("error")) && !request.contains("method")) {
            std::string id_str = request["id"].is_string()
                ? request["id"].get_string()
                : std::to_string(static_cast<int64_t>(request["id"].get_number()));

            std::shared_ptr<CepollClientSession> requester;
            std::string requester_method;
            {
                std::shared_lock lock(pending_mtx_);
                auto it = pending_callbacks_.find(id_str);
                if (it != pending_callbacks_.end()) {
                    requester = it->second.requester.lock();
                    requester_method = it->second.method;
                }
            }
            if (requester) {
                std::string json_str = serialize_json(request);

                // Check if the combined string size would exceed reasonable limits
                // This prevents std::length_error exceptions when appending the delimiter
                if (json_str.size() > ::MAX_MESSAGE_SIZE || message_delimiter_.size() > ::MAX_MESSAGE_SIZE - json_str.size()) {
                    LOG_WARN("Request message with delimiter would be too large, dropping message");
                    return Json(nullptr); // Drop the message to prevent length_error exception, return null result
                }

                std::string msg;
                try {
                    // Pre-allocate the string with the final size to avoid reallocation issues
                    msg.reserve(json_str.size() + message_delimiter_.size());
                    msg.append(json_str);
                    msg.append(message_delimiter_);
                } catch (const std::length_error& e) {
                    LOG_WARN("Failed to create request string: " << e.what() << ", dropping large message");
                    return Json(nullptr); // Drop the message to prevent length_error exception, return null result
                }
                
                // Update stats
                auto& client_stats = muRPC::get_client_stats_registry();
                if (request.contains("result")) {
                    if (session->statistic_enabled()) {
                        client_stats.increment_tx_responses_count(client_id);
                        client_stats.increment_tx_responses_bytes(client_id, msg.length());
                    }
                    if (requester->statistic_enabled()) {
                        client_stats.increment_rx_responses_count(requester->get_client_id());
                        client_stats.increment_rx_responses_bytes(requester->get_client_id(), msg.length());
                    }
                } else {
                    if (session->statistic_enabled()) {
                        client_stats.increment_tx_errors_count(client_id);
                        client_stats.increment_tx_errors_bytes(client_id, msg.length());
                    }
                    if (requester->statistic_enabled()) {
                        client_stats.increment_rx_errors_count(requester->get_client_id());
                        client_stats.increment_rx_errors_bytes(requester->get_client_id(), msg.length());
                    }
                }

                if (session->registered_)
                    send_to_client(requester, msg);
                std::unique_lock lock(pending_mtx_);
                pending_callbacks_.erase(id_str);
            }
            return Json(nullptr); // already processed
        }

        Json response = Json::object();
        response.set("jsonrpc", "2.0");

        if (!request.contains("jsonrpc") || request["jsonrpc"].get_string() != "2.0") {
            return build_error(request.contains("id") ? request["id"] : Json(nullptr),
                               JsonRpcErrorCode::InvalidRequest, "Invalid Request");
        }

        if (!request.contains("method")) {
            return build_error(request.contains("id") ? request["id"] : Json(nullptr),
                               JsonRpcErrorCode::InvalidRequest, "Invalid Request");
        }

        Json id = request.contains("id") ? request["id"] : Json(nullptr);

        // --- Системные методы RPC_CALL_PREFIX.* ---
        if (method == make_system_method_name("registerClient")) {
            if (!request.contains("params") || !request["params"].contains("client_id")) {
                return build_error(id, JsonRpcErrorCode::InvalidParams, "Missing client_id");
            }
            std::string new_client_id = request["params"]["client_id"].get_string();
            {
                std::unique_lock lock(client_mtx_);
                auto it = client_registry_.find(new_client_id);
                if (it != client_registry_.end()) {
                    auto existing_session = it->second.lock();
                    if (existing_session) {
                        // Check if the existing session still corresponds to an active connection
                        auto session_it = client_sessions_.find(existing_session->fd);
                        if (session_it != client_sessions_.end()) {
                            // Клиент действительно зарегистрирован и жив
                            return build_error(id, JsonRpcErrorCode::InvalidParams, "Client already registered");
                        } else {
                            // Старый клиент отключился, удаляем его из реестра
                            client_registry_.erase(it);
                        }
                    } else {
                        // Старый клиент мертв, удаляем его из реестра
                        client_registry_.erase(it);
                    }
                }
                client_registry_[new_client_id] = session;
            }
            session->set_client_id(new_client_id);
            session->registered_ = true;  // Mark client as registered
            client_id = new_client_id;

            // Clean up any methods that might have been owned by stale sessions with the same client ID
            std::vector<std::string> methods_to_clean;
            {
                std::unique_lock lock(client_mtx_);
                for (const auto& [method_name, wp] : method_owner_) {
                    if (auto sp = wp.lock(); sp && sp->get_client_id() == client_id) {
                        // This method is owned by a session with the same client ID
                        // Check if this is the current session or a stale one
                        if (sp.get() != session.get()) {
                            // This is a stale reference, mark for cleanup
                            methods_to_clean.push_back(method_name);
                        }
                    }
                }
            }
            
            // Remove stale method ownership references
            {
                std::unique_lock lock(client_mtx_);
                for (const auto& method_name : methods_to_clean) {
                    method_owner_.erase(method_name);
                }
            }
            
            // Also clean up any stale pending callbacks that might be associated with old sessions 
            // with the same client ID
            std::vector<std::string> pending_to_clean;
            {
                std::unique_lock lock(pending_mtx_);
                for (const auto& [pending_id, wp] : pending_callbacks_) {
                    if (auto sp = wp.requester.lock(); sp && sp->get_client_id() == client_id) {
                        // This callback is associated with a session with the same client ID
                        // Check if this is the current session or a stale one
                        if (sp.get() != session.get()) {
                            // This is a stale reference, mark for cleanup
                            pending_to_clean.push_back(pending_id);
                        }
                    }
                }
            }

            // Remove stale pending callback references
            {
                std::unique_lock lock(pending_mtx_);
                for (const auto& pending_id : pending_to_clean) {
                    pending_callbacks_.erase(pending_id);
                }
            }
            
            // Clean up any stale event subscriptions associated with the old client
            {
                std::unique_lock lock(client_mtx_);
                std::vector<std::string> events_to_clean;
                for (const auto& [event, vec] : event_subscriptions_) {
                    events_to_clean.push_back(event);
                }

                for (const auto& event : events_to_clean) {
                    auto it = event_subscriptions_.find(event);
                    if (it != event_subscriptions_.end()) {
                        auto& vec = it->second;
                        vec.erase(
                            std::remove_if(vec.begin(), vec.end(),
                                [&](const std::weak_ptr<CepollClientSession>& wp) {
                                    auto sp = wp.lock();
                                    return !sp || (sp->get_client_id() == client_id && sp.get() != session.get());
                                }),
                            vec.end()
                        );
                        if (vec.empty()) {
                            event_subscriptions_.erase(it);
                        }
                    }
                }
            }
            
            LOG_INFO("Client registered: " << client_id << ", fd=" << session->fd);
            Json ev = Json::object();
            ev.set("client_id", client_id);
            notify_event(make_system_method_name("clientConnected"), ev);
            response.set("result", Json::object());
            response.set("id", id);
            return response;
        }

        if (method == make_system_method_name("registerMethod")) {
            if (client_id.empty()) {
                return build_error(id, JsonRpcErrorCode::InvalidParams, "Client not registered");
            }
            if (!request.contains("params") || !request["params"].contains("method")) {
                return build_error(id, JsonRpcErrorCode::InvalidParams, "Missing method name");
            }
            std::string mname = request["params"]["method"].get_string();
            if (mname.find(RPC_CALL_PREFIX) == 0) {
                return build_error(id, JsonRpcErrorCode::InvalidParams, "Cannot register system method");
            }
            {
                std::unique_lock lock(client_mtx_);
                auto it = method_owner_.find(mname);
                if (it != method_owner_.end()) {
                    auto existing_owner = it->second.lock();
                    if (existing_owner) {
                        // Check if the existing owner still corresponds to an active connection
                        auto session_it = client_sessions_.find(existing_owner->fd);
                        if (session_it != client_sessions_.end()) {
                            // Владелец метода ещё жив → нельзя перерегистрировать
                            return build_error(id, JsonRpcErrorCode::InvalidParams, "Method already registered");
                        }
                    }
                    // Whether the weak_ptr was valid or not, we remove the old registry entry
                    method_owner_.erase(it);
                }
                method_owner_[mname] = session;
            }
            session->register_method(mname);

            response.set("result", Json::object());
            LOG_INFO("Client [" << client_id << "] registered method: " << mname);
            response.set("id", id);
            return response;
        }

        if (method == make_system_method_name("subscribe")) {
            if (client_id.empty()) {
                return build_error(id, JsonRpcErrorCode::InvalidParams, "Client not registered");
            }
            if (!request.contains("params") || !request["params"].contains("event")) {
                return build_error(id, JsonRpcErrorCode::InvalidParams, "Missing event name");
            }
            std::string event = request["params"]["event"].get_string();
            {
                std::unique_lock lock(client_mtx_);
                event_subscriptions_[event].push_back(session);
            }
            session->subscribe_event(event);
            response.set("result", Json::object());
            LOG_INFO("Client [" << client_id << "] subscribed to event: " << event);
            response.set("id", id);
            return response;
        }

        if (method == make_system_method_name("unsubscribe")) {
            if (!request.contains("params") || !request["params"].contains("event")) {
                return build_error(id, JsonRpcErrorCode::InvalidParams, "Missing event name");
            }
            std::string event = request["params"]["event"].get_string();

            // подписан ли клиент?
            if (session->get_subscriptions().find(event) == session->get_subscriptions().end()) {
                return build_error(id, JsonRpcErrorCode::InvalidParams, "Client is not subscribed to event: " + event);
            }

            session->unsubscribe_event(event);
            {
                std::unique_lock lock(client_mtx_);
                auto it = event_subscriptions_.find(event);
                if (it != event_subscriptions_.end()) {
                    auto& vec = it->second;
                    vec.erase(
                        std::remove_if(vec.begin(), vec.end(),
                            [&](const std::weak_ptr<CepollClientSession>& wp) {
                                auto sp = wp.lock();
                                return !sp || sp.get() == session.get();
                            }),
                        vec.end()
                    );
                    if (vec.empty()) {
                        event_subscriptions_.erase(it);
                    }
                }
            }
            response.set("result", Json::object());
            response.set("id", id);
            LOG_INFO("Client [" << client_id << "] unsubscribed from event: " << event);
            return response;
        }

        if (method == make_system_method_name("keepAlive")) {
            if (!request.contains("id")) {
                // Notification — не отвечаем
                return Json(nullptr);
            }
            // Вызов с id — отвечаем
            Json res = Json::object();
            res.set("status", "ok");
            response.set("result", res);
            response.set("id", id);
            return response;
        }

        if (method == make_system_method_name("getClients")) {
            Json arr = Json::array();
            std::shared_lock lock(client_mtx_);
            for (const auto& [cid, wp] : client_registry_) {
                if (auto sp = wp.lock()) {
                    Json item = Json::object();
                    item.set("client_id", cid);
                    arr.set(arr.array_size(), item);
                }
            }
            response.set("result", arr);
            response.set("id", id);
            return response;
        }

        if (method == make_system_method_name("getClientMethods")) {
            if (!request.contains("params") || !request["params"].contains("client_id")) {
                return build_error(id, JsonRpcErrorCode::InvalidParams, "Missing client_id");
            }
            std::string target_cid = request["params"]["client_id"].get_string();
            Json arr = Json::array();
            std::shared_lock lock(client_mtx_);
            auto it = client_registry_.find(target_cid);
            if (it != client_registry_.end()) {
                if (auto sp = it->second.lock()) {
                    for (const auto& m : sp->get_registered_methods()) {
                        arr.set(arr.array_size(), m);
                    }
                }
            }
            response.set("result", arr);
            response.set("id", id);
            return response;
        }

        if (method == make_system_method_name("getClientSubscriptions")) {
            if (!request.contains("params") || !request["params"].contains("client_id")) {
                return build_error(id, JsonRpcErrorCode::InvalidParams, "Missing client_id");
            }
            std::string target_cid = request["params"]["client_id"].get_string();
            Json arr = Json::array();
            std::shared_lock lock(client_mtx_);
            auto it = client_registry_.find(target_cid);
            if (it != client_registry_.end()) {
                if (auto sp = it->second.lock()) {
                    for (const auto& e : sp->get_subscriptions()) {
                        arr.set(arr.array_size(), e);
                    }
                }
            }
            response.set("result", arr);
            response.set("id", id);
            return response;
        }

        if (method == make_system_method_name("setServerStats")) {
            if (!request.contains("params") || !request["params"].contains("enable")) {
                return build_error(id, JsonRpcErrorCode::InvalidParams, "Missing enable field");
            }
            bool enable;
            try {
                enable = request["params"]["enable"].get_boolean();
            } catch (const std::exception& e) {
                return build_error(id, JsonRpcErrorCode::InvalidParams, e.what());
            }
            session->set_statistic_enabled(enable);
            response.set("id", id);
            response.set("result", "ok");
            return response;
        }

        // --- Обычные методы сервера ---
        {
            std::shared_lock<std::shared_mutex> lock(method_mtx_);

            auto it = method_registry_.find(method);
            if (it != method_registry_.end()) {
                try {
                    Json result = it->second(request);
                    return result;
                } catch (...) {
                    LOG_ABORT("Internal method error for method: " << method);
                    // This code will only execute if MURPC_ABORT_ON_ERROR is not defined
                    return build_error(id, JsonRpcErrorCode::InternalError, "Internal error");
                }
            }
        }

        // --- Метод принадлежит другому клиенту? ---
        {
            std::shared_lock lock(client_mtx_);
            auto it = method_owner_.find(method);
            if (it != method_owner_.end()) {
                if (auto target = it->second.lock()) {
                    std::string target_id = target->get_client_id();
                    auto& client_stats = muRPC::get_client_stats_registry();

                    // Check if the caller is the same as the method owner
                    if (target.get() == session.get()) {
                        // When the same session calls its own registered method, store the original 
                        // caller info and forward the call to itself
                        if (request.contains("id")) {
                            std::string id_str = request["id"].is_string()
                                ? request["id"].get_string()
                                : std::to_string(static_cast<int64_t>(request["id"].get_number()));
                            {
                                std::unique_lock pending_lock(pending_mtx_);
                                pending_callbacks_.emplace(id_str, PendingForwardInfo{session, method});
                            }
                        }
                        Json forward = request;
                        std::string json_str = serialize_json(forward);

                        // Check if the combined string size would exceed reasonable limits
                        // This prevents std::length_error exceptions when appending the delimiter
                        if (json_str.size() > ::MAX_MESSAGE_SIZE || message_delimiter_.size() > ::MAX_MESSAGE_SIZE - json_str.size()) {
                            LOG_WARN("Forward message with delimiter would be too large, dropping message");
                            return Json(nullptr); // Drop the message to prevent length_error exception, return null result
                        }

                        std::string msg;
                        try {
                            // Pre-allocate the string with the final size to avoid reallocation issues
                            msg.reserve(json_str.size() + message_delimiter_.size());
                            msg.append(json_str);
                            msg.append(message_delimiter_);
                        } catch (const std::length_error& e) {
                            LOG_WARN("Failed to create forward string: " << e.what() << ", dropping large message");
                            return Json(nullptr); // Drop the message to prevent length_error exception, return null result
                        }
                        
                        if (target->statistic_enabled()) {
                            // Update rx stats for forwarded call
                            client_stats.increment_rx_requests_count(target_id);
                            client_stats.increment_rx_requests_bytes(target_id, msg.length());
                        }

                        LOG_DEBUG("Forwarding call to method '" << method << "' for client [" << target->get_client_id() << "] (self-call), fd=" << target->fd);
                        if (session->registered_)
                            send_to_client(target, msg);
                        return Json(nullptr); // ответ придёт позже
                    }
                    
                    // Different client - normal forwarding
                    if (request.contains("id")) {
                        std::string id_str = request["id"].is_string()
                            ? request["id"].get_string()
                            : std::to_string(static_cast<int64_t>(request["id"].get_number()));
                        {
                            std::unique_lock pending_lock(pending_mtx_);
                            pending_callbacks_.emplace(id_str, PendingForwardInfo{session, method});
                        }
                    }
                    Json forward = request;
                    std::string json_str = serialize_json(forward);

                    // Check if the combined string size would exceed reasonable limits
                    // This prevents std::length_error exceptions when appending the delimiter
                    if (json_str.size() > ::MAX_MESSAGE_SIZE || message_delimiter_.size() > ::MAX_MESSAGE_SIZE - json_str.size()) {
                        LOG_WARN("Forward message with delimiter would be too large, dropping message");
                        return Json(nullptr); // Drop the message to prevent length_error exception, return null result
                    }

                    std::string msg;
                    try {
                        // Pre-allocate the string with the final size to avoid reallocation issues
                        msg.reserve(json_str.size() + message_delimiter_.size());
                        msg.append(json_str);
                        msg.append(message_delimiter_);
                    } catch (const std::length_error& e) {
                        LOG_WARN("Failed to create forward string: " << e.what() << ", dropping large message");
                        return Json(nullptr); // Drop the message to prevent length_error exception, return null result
                    }

                    lock.unlock();

                    if (target->statistic_enabled()) {
                        // Update rx stats for forwarded call
                        client_stats.increment_rx_requests_count(target_id);
                        client_stats.increment_rx_requests_bytes(target_id, msg.length());
                    }

                    LOG_DEBUG("Forwarding call to method '" << method << "' for client [" << target_id << "]");
                    if (session->registered_)
                        send_to_client(target, msg);
                    return Json(nullptr); // ответ придёт позже
                }
                // If the target session is expired, we don't forward but continue to MethodNotFound error
            }
        }

        // --- Иначе — публикация события (если notification) ---
        if (!request.contains("id")) {
            notify_event(method, request.contains("params") ? request["params"] : Json::object());
            LOG_DEBUG("Publishing event: " << method);
            return Json(nullptr); // notification — без ответа
        }

        return build_error(id, JsonRpcErrorCode::MethodNotFound, "Method '" + method + "' not found on server side");
    }

    Json build_error(const Json& id, JsonRpcErrorCode code, const std::string& msg) {
        Json err = Json::object();
        err.set("jsonrpc", "2.0");
        Json e = Json::object();
        e.set("code", static_cast<int>(code));
        e.set("message", msg);
        err.set("error", e);
        err.set("id", id);
        return err;
    }

    void check_registration_timeouts() {
        std::vector<int> unregistered_stale_fds;
        auto now_reg_check = std::chrono::steady_clock::now();

        // Only perform registration timeout check if it's enabled (non-zero)
        if (registration_timeout_ms_ > 0) {
            {
                std::shared_lock lock(client_mtx_);
                LOG_DEBUG("Keepalive thread: Checking " << client_sessions_.size() << " client sessions for registration timeout");
                for (const auto& [fd, session] : client_sessions_) {
                    // Check if client is not registered and connection time exceeds timeout
                    auto dur = std::chrono::duration_cast<std::chrono::milliseconds>(
                        now_reg_check - session->connection_time_
                    ).count();
                    LOG_DEBUG("Keepalive thread: fd=" << fd << " registered: " << session->registered_
                            << ", connection age: " << dur << "ms, timeout: " << registration_timeout_ms_ << "ms");
                    if (!session->registered_ && dur > registration_timeout_ms_) {
                        LOG_WARN("Registration timeout for unregistered client at fd=" << fd << " after " << dur << " ms");
                        unregistered_stale_fds.push_back(fd);
                    }
                }
            }
        }

        for (int fd : unregistered_stale_fds) {
            // This will remove the client from our tracking and close the socket
            // Only proceed if ce_pool_ is still valid
            if (ce_pool_) {
                ce_pool_remove_connection(ce_pool_, fd);
            }
        }
    }

    int handle_new_connection(int fd) {
        std::shared_ptr<CepollClientSession> session;
        {
            std::shared_lock<std::shared_mutex> lock(client_mtx_);
            auto it = client_sessions_.find(fd);
            if (it != client_sessions_.end()) {
                session = it->second;
            }
        }

        // If session exists, update its connection time
        if (session) {
            session->connection_time_ = std::chrono::steady_clock::now();
            LOG_DEBUG("Updated connection time for existing client fd=" << fd);
        } else {
            // Session doesn't exist yet (first zero-length call), create it now to track the connection
            LOG_DEBUG("Creating session for new connection fd=" << fd << " from zero-length handler call");
            std::shared_ptr<CepollClientSession> new_session =
                std::make_shared<CepollClientSession>(fd, message_delimiter_, "unknown"); // IP will be set later if needed

            {
                std::unique_lock<std::shared_mutex> unique_lock(client_mtx_);
                // Double-check pattern in case another thread created it while we released the lock
                if (client_sessions_.find(fd) == client_sessions_.end()) {
                    client_sessions_[fd] = new_session;

                    // Update connection stats for new connection
                    auto& gstats = muRPC::get_global_stats();
                    gstats.current_connections.fetch_add(1);
                    gstats.total_connected.fetch_add(1);

                    LOG_INFO("Created new session for client fd=" << fd << " from zero-length handler call");
                }
            }
        }
        return 0;
    }

    // Callback function for when data is received on a client connection
    static int handle_client_data(ce_pool_t *pool, int fd, void *data, size_t len, void *user_data) {
        (void)pool; // pool parameter is not needed in this implementation
        Server::Impl *server_impl = static_cast<Server::Impl*>(user_data);
        // If user_data is NULL, it means there was an issue with the connection setup
        if (server_impl == nullptr) {
            return -1; // Remove connection
        }
        return server_impl->process_client_data(fd, static_cast<const char*>(data), len);
    }
    
    int process_client_data(int fd, const char* data, size_t len) {
        LOG_DEBUG("Processing client data for fd=" << fd << ", length " << len);

        // If length is 0, this is a signal from cepoll that a new connection has been established
        // In this case, we check if a session exists and update connection time or create a new one
        if (len == 0) {
            return handle_new_connection(fd);
        }

        std::shared_ptr<CepollClientSession> session;
        {
            std::shared_lock<std::shared_mutex> lock(client_mtx_);
            auto it = client_sessions_.find(fd);
            if (it == client_sessions_.end()) {
                // This is the first message from this client, create a new session
                lock.unlock(); // Unlock before taking unique lock

                // Create a new session for this client
                std::shared_ptr<CepollClientSession> new_session =
                    std::make_shared<CepollClientSession>(fd, message_delimiter_, "unknown"); // IP will be set later if needed
                
                {
                    std::unique_lock<std::shared_mutex> unique_lock(client_mtx_);
                    // Double-check pattern in case another thread created it while we released the lock
                    if (client_sessions_.find(fd) == client_sessions_.end()) {
                        client_sessions_[fd] = new_session;
                        
                        // Update connection stats for new connection
                        auto& gstats = muRPC::get_global_stats();
                        gstats.current_connections.fetch_add(1);
                        gstats.total_connected.fetch_add(1);
                        
                        LOG_DEBUG("Created new session for client fd=" << fd);
                    }
                }
                
                session = new_session;
                LOG_INFO("Client connected, fd=" << session->fd);
            } else {
                session = it->second;
            }
        }

        // In typical cepoll usage with ce_read_until, the handler is called with complete messages
        // that have already been terminated by the delimiter, so normally we don't need to buffer

        std::string message(data, len);
        LOG_DEBUG("Received message from client (fd " << fd << "): " << message.substr(0, 100) << "...");
        
        // Check for message size limits
        if (message.length() > max_message_size_) {
            LOG_WARN("Message exceeds max size limit (size: " << message.length() << ", limit: " << max_message_size_ << ")");
            return -1; // Close the connection
        }

        auto& client_stats = muRPC::get_client_stats_registry();

        try {
            Json request = parse_json(message);

            std::string method;
            if (request.contains("method") && request["method"].is_string()) {
                method = request["method"].get_string();
            } else
                method = "";
            std::string client_id = session->get_client_id();

            LOG_DEBUG("Parsed JSON request from fd=" << fd << ", calling handle_request");
            Json response = handle_request(request, session, method, client_id);

            // Update stats
            if (!method.empty() && !request.contains("result") && !request.contains("error")) {
                // This is a method call, not a response to a previous call
                if (session->statistic_enabled()) {
                    if (request.contains("id")) {
                        client_stats.increment_tx_requests_count(client_id);
                        client_stats.increment_tx_requests_bytes(client_id, len);
                    } else {
                        client_stats.increment_tx_notifications_count(client_id);
                        client_stats.increment_tx_notifications_bytes(client_id, len);
                    }
                }
            }

            // Send response if this was a request (not a notification)
            if (!response.is_null() && response.contains("id")) {
                std::string json_str = serialize_json(response);

                // Check if the combined string size would exceed reasonable limits
                // This prevents std::length_error exceptions when appending the delimiter
                if (json_str.size() > ::MAX_MESSAGE_SIZE || message_delimiter_.size() > ::MAX_MESSAGE_SIZE - json_str.size()) {
                    LOG_WARN("Response with delimiter would be too large, dropping message");
                    send_to_client(session, build_error(response["id"], JsonRpcErrorCode::InternalError, "Response too large").dump() + message_delimiter_);
                    return 0; // Keep connection
                }

                std::string response_str;
                try {
                    // Pre-allocate the string with the final size to avoid reallocation issues
                    response_str.reserve(json_str.size() + message_delimiter_.size());
                    response_str.append(json_str);
                    response_str.append(message_delimiter_);
                } catch (const std::length_error& e) {
                    LOG_WARN("Failed to create response string: " << e.what() << ", dropping large message");
                    send_to_client(session, build_error(response["id"], JsonRpcErrorCode::InternalError, "Response too large").dump() + message_delimiter_);
                    return 0; // Keep connection
                }
                
                // --- ClientStats: server sends response ---
                if (session->statistic_enabled()) {
                    if (response.contains("result")) {
                        client_stats.increment_rx_responses_count(client_id);
                        client_stats.increment_rx_responses_bytes(client_id, response_str.length());
                    } else {
                        client_stats.increment_rx_errors_count(client_id);
                        client_stats.increment_rx_errors_bytes(client_id, response_str.length());
                    }
                }

                LOG_DEBUG("Sending response to client fd=" << fd << ": " << response_str.substr(0, 100) << "...");
                send_to_client(session, response_str);
            }
        } catch (const std::exception& e) {
            LOG_WARN("Error parsing JSON from client fd=" << fd << ": " << e.what());
            LOG_DEVEL("Error data: " << message << "\n===Error data end===");

            LOG_ABORT("Error parsing JSON from client fd=" << fd << ": " << e.what());

            // If we have an ID in the malformed request, try to send an error response
            // (this code will only execute if MURPC_ABORT_ON_ERROR is not defined)
            try {
                // This is a simplified approach - in a real implementation you'd need to 
                // extract the id from the malformed JSON if possible
                Json error_response = build_error(Json(nullptr), JsonRpcErrorCode::ParseError, "Parse error");
                std::string json_str = serialize_json(error_response);

                // Check if the combined string size would exceed reasonable limits
                // This prevents std::length_error exceptions when appending the delimiter
                if (json_str.size() > ::MAX_MESSAGE_SIZE || message_delimiter_.size() > ::MAX_MESSAGE_SIZE - json_str.size()) {
                    LOG_WARN("Error response with delimiter would be too large, dropping message");
                    // Can't send error response if it's too large, so just continue processing
                    return 0; // Keep connection
                }

                std::string error_str;
                try {
                    // Pre-allocate the string with the final size to avoid reallocation issues
                    error_str.reserve(json_str.size() + message_delimiter_.size());
                    error_str.append(json_str);
                    error_str.append(message_delimiter_);
                } catch (const std::length_error& le) {
                    LOG_WARN("Failed to create error response string: " << le.what() << ", dropping large message");
                    // Can't send error response if there's a length_error, so just continue processing
                    return 0; // Keep connection
                }

                // Update rx stats for error responses
                if (session->statistic_enabled()) {
                    client_stats.increment_rx_errors_count(session->get_client_id());
                    client_stats.increment_rx_errors_bytes(session->get_client_id(), error_str.length());
                }

                send_to_client(session, error_str);
            } catch (...) {
                LOG_ABORT("Error sending error response to client fd=" << fd);
                // Ignore errors when sending error response
            }
        }
        
        return 0; // Keep connection
    }

    // Static handler for when a client connection is closed
    static void handle_client_close(ce_pool_t *pool, int fd, void *user_data) {
        (void)pool; // pool parameter is not needed in this implementation
        LOG_DEBUG("[HANDLE_CLIENT_CLOSE] handle_client_close called for fd=" << fd << ", user_data=" << user_data << "\n");
        Server::Impl *server_impl = static_cast<Server::Impl*>(user_data);
        if (server_impl) {
            LOG_DEBUG("[HANDLE_CLIENT_CLOSE] Calling handle_client_disconnection for fd=" << fd << "\n");
            server_impl->handle_client_disconnection(fd);
            LOG_DEBUG("[HANDLE_CLIENT_CLOSE] handle_client_disconnection completed for fd=" << fd << "\n");
        } else {
            LOG_DEBUG("[HANDLE_CLIENT_CLOSE] server_impl is NULL for fd=" << fd << "\n");
        }
        LOG_DEBUG("[HANDLE_CLIENT_CLOSE] handle_client_close completed for fd=" << fd << "\n");
    }
    
    // Called when a client connection is closed
    void handle_client_disconnection(int fd) {
        LOG_DEBUG("Client connection closed: fd=" << fd);
        remove_client(fd);
    }
    
    // Remove a client session
    void remove_client(int fd) {
        LOG_DEBUG("Removing client fd=" << fd);
        std::shared_ptr<CepollClientSession> session;
        {
            std::unique_lock<std::shared_mutex> lock(client_mtx_);
            auto it = client_sessions_.find(fd);
            if (it != client_sessions_.end()) {
                session = it->second;
                session->last_read_mode_ = true;
                client_sessions_.erase(it);
                
                // Remove from global registries
                if (!session->get_client_id().empty()) {
                    client_registry_.erase(session->get_client_id());
                }
                
                // Clean up any methods registered by this client
                std::vector<std::string> methods_to_remove;
                for (const auto& [method, wp] : method_owner_) {
                    if (auto sp = wp.lock(); sp && sp.get() == session.get()) {
                        methods_to_remove.push_back(method);
                    }
                }
                for (const auto& method : methods_to_remove) {
                    method_owner_.erase(method);
                }
                
                // Clean up event subscriptions for this client - this approach avoids issues
                // with multiple threads accessing the same vectors simultaneously
                std::vector<std::string> events_to_check;
                for (const auto& [event, vec] : event_subscriptions_) {
                    events_to_check.push_back(event);
                }

                for (const auto& event_name : events_to_check) {
                    // Check if event still exists (another thread might have removed it)
                    if (event_subscriptions_.count(event_name) == 0) continue;

                    auto& vec = event_subscriptions_[event_name];
                    vec.erase(
                        std::remove_if(vec.begin(), vec.end(),
                            [&](const std::weak_ptr<CepollClientSession>& wp) {
                                // Lock the weak pointer to get a shared pointer temporarily
                                if (auto sp = wp.lock()) {
                                    // This is a live session; return true if it's the session being removed
                                    // to remove it from the subscription list
                                    return sp.get() == session.get();
                                }
                                // If wp.lock() returns nullptr, the weak pointer was already expired
                                // Return true to remove expired weak pointer
                                return true;
                            }),
                        vec.end()
                    );

                    // If the vector is now empty, remove the event subscription completely
                    if (vec.empty()) {
                        event_subscriptions_.erase(event_name);
                    }
                }
                
                // Clean up any pending callbacks associated with this client
                {
                    std::unique_lock pending_lock(pending_mtx_);
                    std::vector<std::string> pending_to_remove;
                    for (const auto& [id, wp] : pending_callbacks_) {
                        if (auto sp = wp.requester.lock(); sp && sp.get() == session.get()) {
                            pending_to_remove.push_back(id);
                        }
                    }
                    for (const auto& id : pending_to_remove) {
                        pending_callbacks_.erase(id);
                    }
                }

                // Also clean up any methods that might still be registered to this specific session
                // (This is in addition to methods cleaned up by client ID in the earlier block)
                std::vector<std::string> session_methods_to_remove;
                for (const auto& [method, wp] : method_owner_) {
                    if (auto sp = wp.lock(); sp && sp.get() == session.get()) {
                        session_methods_to_remove.push_back(method);
                    }
                }
                for (const auto& method : session_methods_to_remove) {
                    method_owner_.erase(method);
                }
            }
        }
        
        if (session) {
            // Update global stats
            auto& gstats = muRPC::get_global_stats();
            gstats.current_connections.fetch_sub(1);
            gstats.total_disconnected.fetch_add(1);

            LOG_INFO("Client [" << session->get_client_id() << "] disconnected, fd=" << session->fd);
        }
    }
    
    void run() {
        // Create the cepoll pool
        ce_pool_ = ce_pool_create(1024); // Max 1024 connections
        if (!ce_pool_) {
            LOG_ERROR("Failed to create cepoll pool");
            startup_success_ = false;
            {
                std::lock_guard<std::mutex> lock(startup_mutex_);
                startup_in_progress_ = false;
            }
            startup_cv_.notify_all();
            return;
        }
        
        running_ = true;
        
        // Enable EPOLLEXCLUSIVE for better performance with multiple worker threads
        ce_pool_set_exclusive_accept(ce_pool_, true);
        LOG_INFO("EPOLLEXCLUSIVE mode enabled for better performance");

        // Debug the delimiter
        LOG_INFO("Setting default delimiter to: '" << message_delimiter_ <<
                  "' (length: " << message_delimiter_.length() << ")");
        
        // Set the delimiter to match muRPC's configured delimiter
        int result = ce_pool_set_delimiter(ce_pool_, message_delimiter_.c_str(), message_delimiter_.length());
        if (result < 0) {
            LOG_ERROR("Failed to set delimiter");
        } else {
            LOG_INFO("Successfully set delimiter");
        }
        
        // Set the default user_data to this server instance for new connections
        result = ce_pool_set_default_user_data(ce_pool_, this);
        if (result < 0) {
            LOG_ERROR("Failed to set default user_data");
        } else {
            LOG_INFO("Successfully set default user_data");
        }

        ce_pool_->max_message_size = max_message_size_;

        // Add the server socket to accept connections
        int server_socket = ce_pool_add_server(ce_pool_, port_, NULL, this);
        
        // Set the default handler for the pool - this will be used for new client connections
        ce_pool_->default_handler = &Server::Impl::handle_client_data;
        // Set the default close handler for all new connections
        ce_pool_->default_close_handler = &Server::Impl::handle_client_close;

        if (server_socket < 0) {
            LOG_ERROR("Failed to create server socket on port " << port_);
            int ret = ce_pool_destroy(ce_pool_);
            if (ret != 0) {
                LOG_WARN("ce_pool_destroy failed with error code: " << ret);
            }
            ce_pool_ = nullptr;
            startup_success_ = false;
            {
                std::lock_guard<std::mutex> lock(startup_mutex_);
                startup_in_progress_ = false;
            }
            startup_cv_.notify_all();
            return;
        }
        
        LOG_INFO("Server listening on port " << port_);

        // Set CPU affinity if configured
        if (!cpu_core_list_.empty()) {
            std::vector<int> cpu_cores_copy = cpu_core_list_; // Make a copy for the C function
            if (ce_pool_set_cpu_affinity(ce_pool_, cpu_cores_copy.data(), static_cast<int>(cpu_cores_copy.size())) < 0) {
                LOG_WARN("Failed to set CPU affinity for cepoll pool");
            } else {
                LOG_INFO("Successfully configured CPU affinity for cepoll pool with " << cpu_core_list_.size() << " cores");
                for (size_t i = 0; i < cpu_core_list_.size(); ++i) {
                    LOG_INFO(" Core " << i << ": CPU " << cpu_core_list_[i]);
                }
            }
        }
        
        // Add worker threads for the multithreaded cepoll implementation
        if (thread_count_ > 0) {
            if (ce_pool_add_worker_threads(ce_pool_, static_cast<int>(thread_count_)) < 0) {
                LOG_ERROR("Failed to add worker threads to cepoll pool");
                worker_threads_initialized_ = false;
            } else {
                LOG_INFO("Successfully added " << thread_count_ << " worker threads");
                worker_threads_initialized_ = true;
            }
        } else {
            worker_threads_initialized_ = true;
        }

        // Keepalive checker - runs in a separate thread
        LOG_INFO("Starting keepalive thread");
        keepalive_thread_ = std::thread([this]() {
            LOG_INFO("Keepalive thread started");
            while (running_.load()) {
                // Sleep in smaller intervals to make shutdown more responsive
                // Check running status every 10ms instead of sleeping full second for even faster response
                bool should_continue = true;
                for (int i = 0; i < 20 && running_.load() && should_continue; ++i) { // Total up to 200ms sleep time
                    std::this_thread::sleep_for(std::chrono::milliseconds(10));
                }

                // Only continue with checks if still running
                if (!running_.load()) break;

                auto now = std::chrono::steady_clock::now();
                std::vector<int> stale_fds;

                {
                    std::shared_lock lock(client_mtx_);
                    for (const auto& [fd, session] : client_sessions_) {
                        auto dur = std::chrono::duration_cast<std::chrono::milliseconds>(
                            now - session->get_last_activity()
                        ).count();
                        if (dur > keepalive_timeout_ms_) {
                            LOG_WARN("Keepalive timeout for client [" << session->get_client_id() << "] fd=" << fd << " at " << dur << " ms");
                            stale_fds.push_back(fd);
                        }
                    }
                }

                // Check if we should stop before removing connections
                if (!running_.load()) break;

                for (int fd : stale_fds) {
                    // This will remove the client from our tracking and close the socket
                    // Only proceed if ce_pool_ is still valid
                    if (ce_pool_) {
                        ce_pool_remove_connection(ce_pool_, fd);
                    }
                }

                // Check if we should stop before registration timeout check
                if (!running_.load()) break;

                // Only check for unregistered client timeouts if ce_pool_ is still valid
                if (ce_pool_) {
                    check_registration_timeouts();
                }

                // Cleanup any remaining expired weak_ptrs in registries
                {
                    // Step 1: Handle pending_callbacks_ with its own mutex
                    {
                        std::vector<std::string> expired_callback_ids;
                        {
                            std::shared_lock lock(pending_mtx_);
                            // Capture expired pending callbacks
                            for (const auto& [id, wp] : pending_callbacks_) {
                                if (wp.requester.expired()) {
                                    expired_callback_ids.push_back(id);
                                }
                            }
                        } // Release pending_mtx shared lock

                        // Check if we should stop before taking exclusive lock
                        if (!running_.load()) break;

                        if (!expired_callback_ids.empty()) {
                            std::unique_lock lock(pending_mtx_);
                            for (const auto& id : expired_callback_ids) {
                                pending_callbacks_.erase(id);
                            }
                        }
                    }

                    // Step 2: Handle client registry cleanup with optimized approach to reduce lock time
                    // First, identify expired entries with a shared lock (non-blocking for other readers)
                    std::vector<std::string> clients_to_remove;
                    std::vector<std::string> methods_to_remove;

                    {
                        std::shared_lock lock(client_mtx_);
                        // Collect expired client registry entries
                        for (const auto& [cid, wp] : client_registry_) {
                            if (wp.expired()) {
                                clients_to_remove.push_back(cid);
                            }
                        }

                        // Collect expired method owner entries
                        for (const auto& [method, wp] : method_owner_) {
                            if (wp.expired()) {
                                methods_to_remove.push_back(method);
                            }
                        }
                    } // Release shared lock

                    // Check if we should stop before taking exclusive lock
                    if (!running_.load()) break;

                    // Now remove the expired entries with exclusive lock (held for minimal time)
                    if (!clients_to_remove.empty() || !methods_to_remove.empty()) {
                        std::unique_lock lock(client_mtx_);
                        for (const std::string& cid : clients_to_remove) {
                            client_registry_.erase(cid);
                        }
                        for (const std::string& method : methods_to_remove) {
                            method_owner_.erase(method);
                        }
                    }

                    // Check if we should stop before processing event subscriptions
                    if (!running_.load()) break;

                    // Step 3: Handle event subscriptions cleanup with optimized approach
                    // Identify events that need cleanup with shared lock
                    std::vector<std::string> events_to_cleanup;
                    {
                        std::shared_lock lock(client_mtx_);
                        for (const auto& [event_name, subscriptions] : event_subscriptions_) {
                            // Check if this event has any expired subscriptions
                            bool has_expired = false;
                            for (const auto& wp : subscriptions) {
                                if (wp.expired()) {
                                    has_expired = true;
                                    break;
                                }
                            }
                            if (has_expired) {
                                events_to_cleanup.push_back(event_name);
                            }
                        }
                    } // Release shared lock

                    // Check if we should stop before taking exclusive lock for event cleanup
                    if (!running_.load()) break;

                    // Now perform the cleanup with exclusive lock (held for minimal time)
                    if (!events_to_cleanup.empty()) {
                        std::unique_lock lock(client_mtx_);
                        for (const std::string& event_name : events_to_cleanup) {
                            auto it = event_subscriptions_.find(event_name);
                            if (it != event_subscriptions_.end()) {
                                // Create a new vector without expired weak_ptrs
                                std::vector<std::weak_ptr<CepollClientSession>> remaining_items;
                                for (const auto& wp : it->second) {
                                    if (!wp.expired()) {
                                        remaining_items.push_back(wp);
                                    }
                                }

                                // Update the vector with only non-expired items
                                it->second = std::move(remaining_items);

                                // Remove the event subscription if no more clients are subscribed
                                if (it->second.empty()) {
                                    event_subscriptions_.erase(it);
                                }
                            }
                        }
                    }
                }
            }
        }); // keepalive lambda

        startup_success_ = true;
        {
            std::lock_guard<std::mutex> lock(startup_mutex_);
            startup_in_progress_ = false;
        }
        startup_cv_.notify_all();

        LOG_INFO("Starting cepoll event loop");
        // Start the main event loop
        ce_pool_run_server(ce_pool_);
        LOG_INFO("cepoll event loop ended");

        // Cleanup
        // Give a brief moment for any pending operations to complete before starting cleanup
        std::this_thread::sleep_for(std::chrono::milliseconds(100));

        // Stop the keepalive thread first to prevent it from trying to access resources during cleanup
        // This is done by the calling code in stop_impl, but we make sure here as well

        // Cleanup
        if (keepalive_thread_.joinable()) {
            keepalive_thread_.join();
        }

        // Close all remaining connections gracefully
        {
            std::unique_lock<std::shared_mutex> lock(client_mtx_);
            for (const auto& [fd, session] : client_sessions_) {
                // Only close the fd, the connection removal should have happened during shutdown
                // But we still need to close the file descriptors that weren't handled by ce_pool_remove_connection
                close(fd); // TODO: Double check if it should be here
            }
            client_sessions_.clear();
        }

        running_ = false;
    }
};

// === Конструкторы Server ===

Server::Server(const std::string& config_json)
{
    Json config = muRPC::parse_json(config_json);
    
    // Parse logging configuration
    bool logging_enabled = true;
    muRPC::LogLevel logging_level = muRPC::LogLevel::INFO;
    std::string log_file = "";
    
    if (config.contains("logging")) {
        auto logging_config = config["logging"];
        if (logging_config.contains("enabled")) {
            logging_enabled = logging_config["enabled"].get_boolean();
        }
        if (logging_config.contains("level")) {
            std::string level_str = logging_config["level"].get_string();
            if (level_str == "ERROR") {
                logging_level = muRPC::LogLevel::ERROR;
            } else if (level_str == "WARN") {
                logging_level = muRPC::LogLevel::WARN;
            } else if (level_str == "INFO") {
                logging_level = muRPC::LogLevel::INFO;
            } else if (level_str == "DEBUG") {
                logging_level = muRPC::LogLevel::DEBUG;
            }
        }
        if (logging_config.contains("file")) {
            log_file = logging_config["file"].get_string();
        }
    }
    
    // Parse CPU core list configuration
    std::vector<int> cpu_core_list;
    if (config.contains("cpu_affinity")) {
        auto cpu_affinity_config = config["cpu_affinity"];
        if (cpu_affinity_config.is_array()) {
            for (size_t i = 0; i < cpu_affinity_config.array_size(); ++i) {
                if (cpu_affinity_config[i].is_number()) {
                    cpu_core_list.push_back(static_cast<int>(cpu_affinity_config[i].get_number()));
                }
            }
        }
    }
    
    // Parse rate limiting configuration
    uint32_t max_requests_per_second = config.contains("max_requests_per_second") ?
        static_cast<uint32_t>(config["max_requests_per_second"].get_number())  : 0; // 0 means no limit
    size_t max_concurrent_requests = config.contains("max_concurrent_requests") ?
        static_cast<size_t>(config["max_concurrent_requests"].get_number())  : 0; // 0 means no limit
    
    pimpl_ = std::make_unique<Impl>(
        config.contains("port") ? static_cast<uint16_t>(config["port"].get_number()) : 8080,
        config.contains("host") ? config["host"].get_string() : "0.0.0.0",
        config.contains("thread_count") ? static_cast<unsigned int>(config["thread_count"].get_number()) :
            (std::thread::hardware_concurrency() ? std::thread::hardware_concurrency() : 4),
        config.contains("keepalive_timeout_ms") ? static_cast<uint32_t>(config["keepalive_timeout_ms"].get_number()) : 5000,
        config.contains("registration_timeout_ms") ? static_cast<uint32_t>(config["registration_timeout_ms"].get_number()) : 0, // Default 0 (disabled)
        config.contains("max_message_size") ? static_cast<size_t>(config["max_message_size"].get_number()) : 4096,
        config.contains("message_delimiter") ? config["message_delimiter"].get_string() : std::string(muRPC::DEFAULT_MESSAGE_DELIMITER),
        max_requests_per_second,
        max_concurrent_requests,
        logging_enabled,
        logging_level,
        log_file,
        cpu_core_list
    );
    
    // Set startup_in_progress to true before starting the thread
    pimpl_->startup_in_progress_ = true;

    // Start the server in a separate thread after initialization
    pimpl_->server_thread_ = std::thread([this]() {
        pimpl_->run();
    });

    // Wait for startup to complete with timeout and check if it was successful
    std::unique_lock<std::mutex> lock(pimpl_->startup_mutex_);
    // Wait for up to 2 seconds for startup to complete
    bool startup_completed = pimpl_->startup_cv_.wait_for(
        lock,
        std::chrono::seconds(2),
        [this] { return !pimpl_->startup_in_progress_.load(); }
    );

    if (!startup_completed) {
        // Server thread didn't signal completion within timeout
        LOG_ERROR("Server startup timed out after 2 seconds");
        if (pimpl_->server_thread_.joinable()) {
            pimpl_->server_thread_.join();
        }
        throw std::runtime_error("Server startup timed out - unable to bind to port " + std::to_string(pimpl_->port_));
    }

    if (!pimpl_->startup_success_.load()) {
        if (pimpl_->server_thread_.joinable()) {
            pimpl_->server_thread_.join();
        }
        throw std::runtime_error("Failed to bind server to port " + std::to_string(pimpl_->port_));
    }
}

Server::Server(const Json& config)
{
    // Parse logging configuration
    bool logging_enabled = true;
    muRPC::LogLevel logging_level = muRPC::LogLevel::INFO;
    std::string log_file = "";
    
    if (config.contains("logging")) {
        auto logging_config = config["logging"];
        if (logging_config.contains("enabled")) {
            logging_enabled = logging_config["enabled"].get_boolean();
        }
        if (config.contains("level")) {
            std::string level_str = logging_config["level"].get_string();
            if (level_str == "ERROR") {
                logging_level = muRPC::LogLevel::ERROR;
            } else if (level_str == "WARN") {
                logging_level = muRPC::LogLevel::WARN;
            } else if (level_str == "INFO") {
                logging_level = muRPC::LogLevel::INFO;
            } else if (level_str == "DEBUG") {
                logging_level = muRPC::LogLevel::DEBUG;
            }
        }
        if (logging_config.contains("file")) {
            log_file = logging_config["file"].get_string();
        }
    }
    
    // Parse CPU core list configuration
    std::vector<int> cpu_core_list;
    if (config.contains("cpu_affinity")) {
        auto cpu_affinity_config = config["cpu_affinity"];
        if (cpu_affinity_config.is_array()) {
            for (size_t i = 0; i < cpu_affinity_config.array_size(); ++i) {
                if (cpu_affinity_config[i].is_number()) {
                    cpu_core_list.push_back(static_cast<int>(cpu_affinity_config[i].get_number()));
                }
            }
        }
    }
    
    // Parse rate limiting configuration
    uint32_t max_requests_per_second = config.contains("max_requests_per_second") ? 
        static_cast<uint32_t>(config["max_requests_per_second"].get_number())  : 0; // 0 means no limit
    size_t max_concurrent_requests = config.contains("max_concurrent_requests") ? 
        static_cast<size_t>(config["max_concurrent_requests"].get_number())  : 0; // 0 means no limit
    
    pimpl_ = std::make_unique<Impl>(
        config.contains("port") ? static_cast<uint16_t>(config["port"].get_number()) : 8080,
        config.contains("host") ? config["host"].get_string() : "0.0.0.0",
        config.contains("thread_count") ? static_cast<unsigned int>(config["thread_count"].get_number()) :
            (std::thread::hardware_concurrency() ? std::thread::hardware_concurrency() : 4),
        config.contains("keepalive_timeout_ms") ? static_cast<uint32_t>(config["keepalive_timeout_ms"].get_number()) : 5000,
        config.contains("registration_timeout_ms") ? static_cast<uint32_t>(config["registration_timeout_ms"].get_number()) : 0, // Default 0 (disabled)
        config.contains("max_message_size") ? static_cast<size_t>(config["max_message_size"].get_number()) : 4096,
        config.contains("message_delimiter") ? config["message_delimiter"].get_string() : std::string(muRPC::DEFAULT_MESSAGE_DELIMITER),
        max_requests_per_second,
        max_concurrent_requests,
        logging_enabled,
        logging_level,
        log_file,
        cpu_core_list
    );
    
    // Set startup_in_progress to true before starting the thread
    pimpl_->startup_in_progress_ = true;

    // Start the server in a separate thread after initialization
    pimpl_->server_thread_ = std::thread([this]() {
        pimpl_->run();
    });

    // Wait for startup to complete with timeout and check if it was successful
    std::unique_lock<std::mutex> lock(pimpl_->startup_mutex_);
    // Wait for up to 2 seconds for startup to complete
    bool startup_completed = pimpl_->startup_cv_.wait_for(
        lock,
        std::chrono::seconds(2),
        [this] { return !pimpl_->startup_in_progress_.load(); }
    );

    if (!startup_completed) {
        // Server thread didn't signal completion within timeout
        LOG_ERROR("Server startup timed out after 2 seconds");
        if (pimpl_->server_thread_.joinable()) {
            pimpl_->server_thread_.join();
        }
        throw std::runtime_error("Server startup timed out - unable to bind to port " + std::to_string(pimpl_->port_));
    }

    if (!pimpl_->startup_success_.load()) {
        if (pimpl_->server_thread_.joinable()) {
            pimpl_->server_thread_.join();
        }
        throw std::runtime_error("Failed to bind server to port " + std::to_string(pimpl_->port_));
    }
}

Server::~Server() {
    stop();
}

void Server::register_method(const std::string& name, MethodHandler handler) {
    std::unique_lock<std::shared_mutex> lock(pimpl_->method_mtx_);
    pimpl_->method_registry_[name] = std::move(handler);
    LOG_INFO("Registered local method: " << name);
}

void Server::stop() {
    pimpl_->stop_impl(); // Ensure server is stopped before joining
    if (pimpl_->server_thread_.joinable()) {
        pimpl_->server_thread_.join();
    }
}

Server::Stats Server::get_stats() const {
    LOG_DEBUG("Server::get_stats() called\n");
    Server::Stats total{};
    size_t current_conn, total_conn, total_disconn;
    LOG_DEBUG("Calling ce_get_stats()");
    ce_get_stats(&current_conn, &total_conn, &total_disconn);
    LOG_DEBUG("ce_get_stats returned: current=" << current_conn << ", total=" << total_conn << ", disconnected=" << total_disconn << "\n");
    total.current_connections = current_conn;
    total.total_connected = total_conn;
    total.total_disconnected = total_disconn;
    return total;
}

} // namespace muRPC
