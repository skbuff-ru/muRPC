// src/client.cpp
// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
#include <muRPC/client.hpp>
#include <muRPC/error_codes.hpp>
#include <log.hpp>
#include <cepoll/include/cepoll.h>
#include <thread>
#include <mutex>
#include <map>
#include <atomic>
#include <iostream>
#include <condition_variable>
#include <unordered_map>
#include <future>
#include <queue>
#include <sys/socket.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <netdb.h>
#include <cstring>
#include <fcntl.h>
#include <functional>
#include <memory>

namespace {
    // Define a reasonable maximum message size to prevent length_error exceptions
    const size_t MAX_MESSAGE_SIZE = std::string{}.max_size() / 2;
}

using namespace muRPC;

struct Client::Impl {
    ce_pool_t* ce_pool_{nullptr};
    std::thread client_thread_;
    std::atomic<bool> running_{false};
    std::unordered_map<std::string, std::function<void(const Json&)>> notification_handlers_;
    mutable std::mutex notification_handlers_mutex_;
    std::string client_id_;
    std::map<std::string, MethodHandler> method_handlers_;
    mutable std::mutex handlers_mutex_;

    // Для асинхронного чтения и записи
    std::queue<std::string> write_queue_;
    std::mutex write_mutex_;
    std::atomic<bool> write_in_progress_{false};
    const size_t max_message_size_;
    std::string message_delimiter_;  // Customizable message delimiter

    // Глобальный таймаут для вызовов (из конфига)
    std::chrono::milliseconds call_timeout_;

    // Keepalive
    std::chrono::milliseconds keepalive_interval_;
    std::atomic<bool> keepalive_active_{false}; // TODO: Возможно он не нужен. Чем тебе running_ не устроил?

    // Ожидающие вызовы: id -> callback + timer
    struct PendingCall {
        std::function<void(Json)> callback;
        std::chrono::steady_clock::time_point timeout_time;
        bool timed_out{false};
    };
    std::unordered_map<std::string, PendingCall> pending_calls_;
    mutable std::mutex pending_calls_mutex_;

    // Handler для уведомления о разрыве соединения
    std::function<void()> connection_lost_handler_;
    // Mutex to protect connection_lost_handler_ during sync calls
    mutable std::mutex connection_handler_mutex_;

    // Client socket file descriptor
    int client_socket_fd_{-1};

    // Timeout management
    std::thread timeout_manager_thread_;
    std::atomic<bool> timeout_manager_running_{false};
    
    // Condition variable to wake up timeout manager when new calls are added
    std::condition_variable timeout_cv_;
    std::mutex timeout_mutex_;

    // Keepalive thread
    std::thread keepalive_thread_;

    Impl(const muRPC::Json& config, std::function<void()> connection_lost_handler)
        : max_message_size_(config.contains("max_message_size") ? static_cast<size_t>(config["max_message_size"].get_number()) : 4096)
        , message_delimiter_(config.contains("message_delimiter") ? config["message_delimiter"].get_string() : std::string(muRPC::DEFAULT_MESSAGE_DELIMITER))
        , call_timeout_(
            config.contains("call_timeout_ms")
                ? std::chrono::milliseconds(static_cast<uint32_t>(config["call_timeout_ms"].get_number()))
                : std::chrono::seconds(30)
          )
        , keepalive_interval_(
            config.contains("keepalive_interval_ms")
                ? std::chrono::milliseconds(static_cast<uint32_t>(config["keepalive_interval_ms"].get_number()))
                : std::chrono::milliseconds(2000)
          )
        , connection_lost_handler_(std::move(connection_lost_handler))
    {

        // Create the cepoll pool
        ce_pool_ = ce_pool_create(1); // Max 1 connections (just our client connection)
        if (!ce_pool_) {
            throw std::runtime_error("Failed to create cepoll pool");
        }

        // Set the delimiter to match muRPC's configured delimiter
        int result = ce_pool_set_delimiter(ce_pool_, message_delimiter_.c_str(), message_delimiter_.length());
        if (result < 0) {
            LOG_ERROR("Failed to set delimiter");
        }

        std::string host = config.contains("host") ? config["host"].get_string() : "127.0.0.1";
        uint16_t port = config.contains("port") ? static_cast<uint16_t>(config["port"].get_number()) : 8080;

        ce_pool_->max_message_size = max_message_size_;

        // Connect to server using cepoll function
        client_socket_fd_ = ce_pool_connect_to_server(
            ce_pool_,
            host.c_str(),
            port,
            &Client::Impl::handle_server_data,
            &Client::Impl::handle_connection_close,
            this
        );

        if (client_socket_fd_ < 0) {
            int ret = ce_pool_destroy(ce_pool_);
            if (ret != 0) {
                LOG_WARN("ce_pool_destroy failed with error code: " << ret);
            }
            ce_pool_ = nullptr;
            throw std::runtime_error("Failed to connect to server: " + host + ":" + std::to_string(port));
        }

        // Start the event loop immediately
        start_event_loop_if_needed();
    }

    ~Impl() {
        stop();
    }

    void start_timeout_manager() {
        // Check if already running
        if (timeout_manager_running_.load()) {
            return;
        }
        
        // Use atomic compare_exchange to avoid race conditions
        bool expected = false;
        if (!timeout_manager_running_.compare_exchange_strong(expected, true)) {
            // Already running
            return;
        }
        
        // Start timeout manager thread
        timeout_manager_thread_ = std::thread([this]() {
            while (timeout_manager_running_) {
                // Check for timed out calls
                std::vector<std::pair<std::string, std::function<void(Json)>>> timed_out_calls;
                
                // Find all timed out calls
                std::vector<std::pair<std::function<void(Json)>, Json>> local_timed_out_calls;
                {
                    std::lock_guard<std::mutex> lock(pending_calls_mutex_);
                    auto now = std::chrono::steady_clock::now();
                    for (auto it = pending_calls_.begin(); it != pending_calls_.end();) {
                        if (it->second.timed_out || now >= it->second.timeout_time) {
                            // Mark as timed out and collect callback
                            Json err = Json::object();
                            err.set("jsonrpc", "2.0");
                            err.set("id", it->first);
                            Json e = Json::object();
                            e.set("code", static_cast<int>(JsonRpcErrorCode::CallTimeout));
                            e.set("message", "Call timeout");
                            err.set("error", e);
                            
                            local_timed_out_calls.emplace_back(std::make_pair(std::move(it->second.callback), std::move(err)));
                            
                            it = pending_calls_.erase(it);
                        } else {
                            ++it;
                        }
                    }
                }
                
                // Execute the callbacks outside the lock to prevent deadlocks
                for (auto& pair : local_timed_out_calls) {
                    if (pair.first) {
                        pair.first(std::move(pair.second));
                    }
                }
                
                // Check every 100ms for efficiency
                std::unique_lock<std::mutex> cv_lock(timeout_mutex_);
                timeout_cv_.wait_for(cv_lock, std::chrono::milliseconds(100), [this] { 
                    return !timeout_manager_running_.load(); 
                });
            }
        });
    }

    void stop_timeout_manager() {
        if (timeout_manager_running_.exchange(false)) {
            // Signal the timeout manager to stop
            {
                std::lock_guard<std::mutex> lock(timeout_mutex_);
            }
            timeout_cv_.notify_all();
            
            if (timeout_manager_thread_.joinable()) {
                timeout_manager_thread_.join();
            }
        }
    }

    void stop() {
        // Use compare_exchange to ensure stop() is only executed once
        bool expected = true;
        if (!running_.compare_exchange_strong(expected, false)) {
            // Already stopping or stopped, return early
            return;
        }

        keepalive_active_ = false;

        // Remove the connection properly using cepoll before stopping the pool
        if (ce_pool_ && client_socket_fd_ >= 0) {
            ce_pool_remove_connection(ce_pool_, client_socket_fd_);
            client_socket_fd_ = -1;
        }

        // Stop timeout manager before stopping the main event loop
        stop_timeout_manager();

        // Stop keepalive thread before stopping the main event loop
        if (keepalive_thread_.joinable()) {
            keepalive_thread_.join();
        }

        // Wait for any pending write operations to finish
        // Give them a short time to complete gracefully
        int wait_count = 0;
        while (write_in_progress_.load() && wait_count < 500) { // Wait up to 5000ms
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
            wait_count++;
        }

        if (ce_pool_) {
            ce_pool_stop(ce_pool_);
        }

        // Join client thread with a timeout to prevent indefinite hanging
        if (client_thread_.joinable()) {
            // Wait for the client thread to finish with a timeout
            std::future<void> future = std::async(std::launch::async, [this]() {
                client_thread_.join();
            });

            if (future.wait_for(std::chrono::seconds(5)) == std::future_status::timeout) {
                LOG_WARN("Client thread join timed out, may indicate a hanging issue");
            }
        }

        if (ce_pool_) {
            int ret = ce_pool_destroy(ce_pool_);
            if (ret != 0) {
                LOG_WARN("ce_pool_destroy failed with error code: " << ret);
            }
            ce_pool_ = nullptr;
        }

        // Clear any pending calls to prevent callbacks after destruction
        {
            std::lock_guard<std::mutex> lock(pending_calls_mutex_);
            pending_calls_.clear();
        }

        // Clear the write queue to prevent processing after destruction
        {
            std::lock_guard<std::mutex> lock(write_mutex_);
            while (!write_queue_.empty()) {
                write_queue_.pop();
            }
        }

        // Additional sleep to ensure all operations are fully completed
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }

    void start_event_loop_if_needed() {
        // Check if already running or stopping
        if (running_.load()) {
            return;
        }

        // Use atomic compare_exchange to avoid race conditions
        bool expected = false;
        if (!running_.compare_exchange_strong(expected, true)) {
            // Already running
            return;
        }

        // Start timeout manager
        start_timeout_manager();

        // Start keepalive if interval > 0
        if (keepalive_interval_.count() > 0) {
            keepalive_active_ = true;
            keepalive_thread_ = std::thread([this]() {
                while (keepalive_active_ && running_.load()) {  // Use load() for thread safety
                    auto start = std::chrono::steady_clock::now();
                    while (running_.load() && keepalive_active_ && (std::chrono::steady_clock::now() - start) < keepalive_interval_) {
                        std::this_thread::sleep_for(std::chrono::milliseconds(100));
                    }

                    if (running_.load() && keepalive_active_) {  // Use load() for thread safety
                        // Отправляем make_system_method_name("keepAlive") как notification (без id)
                        Json msg = Json::object();
                        msg.set("jsonrpc", "2.0");
                        msg.set("method", make_system_method_name("keepAlive"));
                        send_json(msg);
                    }
                }
            });
        }

        // Run the event loop in a dedicated thread
        client_thread_ = std::thread([this]() {
            try {
                // Run the cepoll event loop - this will block until ce_pool_stop() is called
                ce_pool_run_client(ce_pool_);
            } catch (const std::exception& e) {
                if (running_.load()) {  // Use load() to get current value safely
                    std::cerr << "Client cepoll run exception: " << e.what() << std::endl;
                }
                LOG_ABORT("Client cepoll run exception: " << e.what());
            }
        });

        // Wait a little to ensure the event loop has started
        // This helps avoid race conditions where operations try to happen before the loop starts
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }

    void notify_connection_lost() {
        if (connection_lost_handler_) {
            try {
                connection_lost_handler_();
            } catch (const std::exception& e) {
                LOG_ABORT("Error in connection lost handler: " << e.what());
            }
        }
    }

    static constexpr size_t MAX_WRITE_QUEUE_SIZE = 1000;  // Prevent memory exhaustion under high load
    
    void send_json(const Json& msg) {
        std::string json_str = serialize_json(msg);

        // Check if the combined string size would exceed reasonable limits
        // This prevents std::length_error exceptions when appending the delimiter
        // Use a reasonable limit that is well below std::string::max_size()
        if (json_str.size() > ::MAX_MESSAGE_SIZE || message_delimiter_.size() > ::MAX_MESSAGE_SIZE - json_str.size()) {
            LOG_WARN("JSON message with delimiter would be too large, dropping message");
            return;
        }

        std::string s;
        try {
            // Pre-allocate the string with the final size to avoid reallocation issues
            s.reserve(json_str.size() + message_delimiter_.size());
            s.append(json_str);
            s.append(message_delimiter_);
        } catch (const std::length_error& e) {
            LOG_WARN("Failed to create message string: " << e.what() << ", dropping large message");
            return; // Drop the message to prevent length_error exception
        }

        std::lock_guard<std::mutex> lock(write_mutex_);

        // Check queue size to prevent memory exhaustion in high-load scenarios
        if (write_queue_.size() >= MAX_WRITE_QUEUE_SIZE) {
            LOG_DEVEL("[CLIENT] Write queue is full (" << write_queue_.size() << " messages), dropping message to prevent memory exhaustion");
            return; // Drop the message to prevent memory exhaustion
        }

        write_queue_.push(std::move(s));

        // Process the write queue if not already being processed
        if (!write_in_progress_.load() && running_) {
            // Since we can't directly make epoll monitor for write readiness in the existing library,
            // we'll use the socket directly but need to make sure it's safe to call from any thread
            // Try to atomically set the write_in_progress_ flag to avoid race conditions
            bool expected = false;
            if (write_in_progress_.compare_exchange_strong(expected, true)) {
                // Use a single dedicated thread to process the queue instead of spawning many threads
                std::thread([this]() {
                    process_write_queue();
                }).detach(); // Not ideal, but stop() will wait for write_in_progress_ become false
            }
        }
    }

    void process_write_queue() {
        try {
            // Check if we're still running at the beginning of the function
            if (!running_) {
                write_in_progress_.store(false);
                return;
            }

            // Process all messages in the queue continuously until empty
            while (true) {
                std::string msg;

                // Extract one message from the queue
                {
                    std::lock_guard<std::mutex> lock(write_mutex_);
                    if (write_queue_.empty()) {
                        write_in_progress_.store(false);
                        return; // Queue is empty, exit processing
                    }
                    msg = write_queue_.front();
                    write_queue_.pop();
                }

                // Check if we're still running before sending
                if (!running_) {
                    write_in_progress_.store(false);
                    return;
                }

                // Send the message using the socket directly but in a non-blocking way
                size_t total_sent = 0;
                const size_t msg_len = msg.length();
                while (total_sent < msg_len && running_) {
                    // Check if we're still running before continuing
                    if (!running_) {
                        write_in_progress_.store(false);
                        return;
                    }

                    // Check the fd under the same mutex that protects write operations to avoid race conditions
                    int current_fd = -1;
                    ssize_t sent = -1;
                    {
                        std::lock_guard<std::mutex> lock(write_mutex_);
                        current_fd = client_socket_fd_;

                        // Check if the file descriptor is valid before attempting to send
                        if (current_fd < 0) {
                            LOG_WARN("Attempted to send to invalid fd=" << current_fd);
                            write_in_progress_.store(false);

                            // Clear the write queue to prevent further attempts to send to invalid fd
                            while (!write_queue_.empty()) {
                                write_queue_.pop();
                            }

                            return;
                        }

                        // Perform the send operation while holding the lock to prevent race conditions
                        // This ensures that the file descriptor doesn't change during the send
                        sent = send(current_fd, msg.c_str() + total_sent,
                                  msg_len - total_sent, MSG_NOSIGNAL);
                    } // Release the lock after the send operation
                    if (sent > 0) {
                        total_sent += (size_t)sent;
                    } else if (sent < 0) {
                        if (errno == EAGAIN || errno == EWOULDBLOCK) {
                            // Socket not ready, sleep briefly and try again
                            std::this_thread::sleep_for(std::chrono::microseconds(100));
                            continue;
                        } else {
                            // Error occurred - remove the connection properly using cepoll
                            // The fd was already checked and used in the same locked section above
                            if (ce_pool_ && current_fd >= 0) {
                                ce_pool_remove_connection(ce_pool_, current_fd);
                            }

                            // Stop the write queue processing and clear any pending messages
                            write_in_progress_.store(false);

                            // Clear the write queue to prevent further attempts to send to invalid fd
                            {
                                std::lock_guard<std::mutex> lock(write_mutex_);
                                while (!write_queue_.empty()) {
                                    write_queue_.pop();
                                }
                            }

                            // Notify about connection loss if we're still running
                            if (running_) {
                                notify_connection_lost();
                            }

                            return;
                        }
                    } else {
                        // sent == 0, which is unusual for send
                        std::this_thread::sleep_for(std::chrono::microseconds(100));
                        break;
                    }
                }

                LOG_DEVEL("[CLIENT] Write completed: " << total_sent << " bytes");
            }
        } catch (...) {
            write_in_progress_.store(false);
            throw;
        }
    }

    // Static handler for when data is received from server
    static int handle_server_data(ce_pool_t *pool, int fd, void *data, size_t len, void *user_data) {
        (void)pool; // pool parameter is not needed in this implementation
        Client::Impl *client_impl = static_cast<Client::Impl*>(user_data);
        if (client_impl == nullptr) {
            return -1; // Remove connection
        }
        return client_impl->process_server_data(fd, static_cast<const char*>(data), len);
    }

    int process_server_data(int fd, const char* data, size_t len) {
        (void)fd; // fd is available if needed for logging or other purposes
        std::string message(data, len);
        
        try {
            Json msg = parse_json(message);

            // === Это ответ на наш запрос? (есть "id", нет "method") ===
            if (msg.contains("id") && !msg.contains("method")) {
                std::string id_str;
                if (msg["id"].is_string()) {
                    id_str = msg["id"].get_string();
                } else if (msg["id"].is_number()) {
                    id_str = std::to_string(static_cast<int64_t>(msg["id"].get_number()));
                } else {
                    LOG_DEVEL("[CLIENT " << client_id_ << "] Error data: " << message << "\n===Error data end===");
                    throw std::invalid_argument("Invalid 'id' type");
                }

                std::function<void(Json)> callback;
                {
                    std::lock_guard lock(pending_calls_mutex_);
                    auto it = pending_calls_.find(id_str);
                    if (it != pending_calls_.end()) {
                        // Check if the call has already timed out
                        if (it->second.timed_out) {
                            LOG_WARN("[CLIENT] Received response for timed-out call: " << id_str);
                            return 0; // Keep connection
                        }
                        callback = std::move(it->second.callback);
                        pending_calls_.erase(it);
                    } else {
                        // Нет ожидающего вызова — игнорируем
                        LOG_DEBUG("[CLIENT] Received response for non-pending call: " << id_str);
                        return 0; // Keep connection
                    }
                }
                if (callback) {
                    callback(std::move(msg));
                }
                return 0; // Keep connection
            }
            // === Это вызов метода (есть "method" и "id") ===
            if (msg.contains("method") && msg.contains("id")) {
                std::string method = msg["method"].get_string();
                LOG_DEVEL("[CLIENT] Handling incoming call: " << method);
                Json params = msg.contains("params") ? msg["params"] : Json::array();
                Json result = Json(nullptr);
                {
                    std::lock_guard lock(handlers_mutex_);
                    auto it = method_handlers_.find(method);
                    if (it != method_handlers_.end()) {
                        result = it->second(params);
                    }
                }
                Json resp = Json::object();
                resp.set("jsonrpc", "2.0");
                resp.set("id", msg["id"]);
                if (result.is_null()) {
                    Json err = Json::object();
                    err.set("code", static_cast<int>(JsonRpcErrorCode::MethodNotFound));
                    err.set("message", "Method '" + method + "' not found on client side");
                    resp.set("error", err);
                } else {
                    resp.set("result", result);
                }
                send_json(resp);
                return 0; // Keep connection
            }
            // === Это уведомление (есть "method", нет "id") ===
            if (msg.contains("method") && !msg.contains("id")) {
                std::string method = msg["method"].get_string();
                Json params = msg.contains("params") ? msg["params"] : Json::object();
                {
                    std::lock_guard lock(notification_handlers_mutex_);
                    auto it = notification_handlers_.find(method);
                    if (it != notification_handlers_.end()) {
                        it->second(params);
                    }
                }
                return 0; // Keep connection
            }
        } catch (const std::exception& e) {
            std::cerr << "[CLIENT " << client_id_ << "] Error processing message: " << e.what() << std::endl;
            LOG_DEVEL("[CLIENT " << client_id_ << "] Error data: " << message << "\n===Error data end===");
        }
        
        return 0; // Keep connection
    }

    // Static handler for when the connection is closed
    static void handle_connection_close(ce_pool_t *pool, int fd, void *user_data) {
        (void)pool; (void)fd; // unused parameters
        Client::Impl *client_impl = static_cast<Client::Impl*>(user_data);
        if (client_impl) {
            client_impl->handle_connection_closed();
        }
    }
    
    void handle_connection_closed() {
        LOG_INFO("Connection to server closed");
        if (running_) {
            notify_connection_lost();
        }
    }

    void call_impl(const std::string& method, const Json& params, std::string id_str, std::function<void(Json)> callback) {
        // Start the event loop if it hasn't been started yet
        start_event_loop_if_needed();
        
        {
            std::unique_lock pending_calls_lock(pending_calls_mutex_);
            auto [it, inserted] = pending_calls_.try_emplace(
                id_str,
                PendingCall{std::move(callback), std::chrono::steady_clock::now() + call_timeout_}
            );
            if (!inserted) {
                // Вызываем колбэк с ошибкой дубликата
                Json err = Json::object();
                err.set("jsonrpc", "2.0");
                err.set("id", id_str);
                Json e = Json::object();
                e.set("code", static_cast<int>(JsonRpcErrorCode::InvalidRequest));
                e.set("message", "Duplicate call ID");
                err.set("error", e);
                // Освобождаем мьютекс ДО вызова
                pending_calls_lock.unlock(); // ← явно выходим из критической секции
                callback(std::move(err));
                return;
            }

            // Notify timeout manager that there's a new pending call
            {
                std::lock_guard<std::mutex> timeout_lock(timeout_mutex_);
            }
            timeout_cv_.notify_one();
        }
        Json request = Json::object();
        request.set("jsonrpc", "2.0");
        request.set("method", method);
        request.set("params", params);
        // id_str guaranteed non-empty in call()
        if (auto num_id = std::strtoll(id_str.c_str(), nullptr, 10);
            std::to_string(num_id) == id_str && num_id >= 0) {
            request.set("id", static_cast<int64_t>(num_id));
        } else {
            request.set("id", id_str);
        }
        send_json(request);
    }
};

Client::Client(const std::string& config_json, std::function<void()> connection_lost_handler)
    : connection_lost_handler_(std::move(connection_lost_handler))
{
    Json config = muRPC::parse_json(config_json);
    pimpl_ = std::make_unique<Impl>(config, connection_lost_handler_);
    // После создания Impl — регистрируем клиента, если указан client_id
    if (config.contains("client_id")) {
        register_client(config["client_id"].get_string());
    }
}

Client::Client(const muRPC::Json& config, std::function<void()> connection_lost_handler)
    : connection_lost_handler_(std::move(connection_lost_handler))
    , pimpl_(std::make_unique<Impl>(config, connection_lost_handler_)) {
    // После создания Impl — регистрируем клиента, если указан client_id
    if (config.contains("client_id")) {
        register_client(config["client_id"].get_string());
    }
}

Client::~Client() = default;

// === Асинхронные вызовы ===
void Client::call(const std::string& method, const Json& params, std::function<void(Json)> callback) {
    static std::atomic<int64_t> next_id{1};
    std::string id_str = std::to_string(next_id++);
    pimpl_->call_impl(method, params, id_str, std::move(callback));
}

// === Синхронные вызовы ===
Json Client::call_sync(const std::string& method, const Json& params) {
    if (!pimpl_ || !pimpl_->running_.load() || pimpl_->client_socket_fd_ < 0) {
        Json err = Json::object();
        err.set("jsonrpc", "2.0");
        err.set("id", Json(nullptr));
        Json e = Json::object();
        e.set("code", static_cast<int>(JsonRpcErrorCode::ConnectionLost));
        e.set("message", "Client is not connected to server");
        err.set("error", e);
        return err;
    }

    // Start the event loop if it hasn't been started yet
    pimpl_->start_event_loop_if_needed();

    std::atomic<bool> connection_ok{true};

    // Use mutex to make handler modification thread-safe
    std::function<void()> original_handler_copy;
    {
        std::lock_guard<std::mutex> handler_lock(pimpl_->connection_handler_mutex_);
        original_handler_copy = pimpl_->connection_lost_handler_;
        pimpl_->connection_lost_handler_ = [original_handler_copy, &connection_ok]() mutable {
            connection_ok.store(false);
            if (original_handler_copy) {
                original_handler_copy();
            }
        };
    }

    // Use a shared pointer to hold synchronization state to avoid issues with local variable lifetimes
    struct SyncState {
        std::mutex mutex;
        std::condition_variable cv;
        bool ready = false;
        Json result;
    };
    auto state = std::make_shared<SyncState>();

    call(method, params, [state](Json r) {
        std::lock_guard<std::mutex> lock(state->mutex);
        state->result = std::move(r);
        state->ready = true;
        state->cv.notify_one();
    });

    // Ждем с проверкой разрыва соединения
    std::unique_lock<std::mutex> lock(state->mutex);
    bool completed = state->cv.wait_for(lock, pimpl_->call_timeout_, [state] { return state->ready; });

    // Восстанавливаем оригинальный handler
    {
        std::lock_guard<std::mutex> handler_lock(pimpl_->connection_handler_mutex_);
        pimpl_->connection_lost_handler_ = original_handler_copy;
    }

    if (!connection_ok.load()) {
        // Разрыв соединения
        Json err = Json::object();
        err.set("jsonrpc", "2.0");
        err.set("id", Json(nullptr));
        Json e = Json::object();
        e.set("code", static_cast<int>(JsonRpcErrorCode::ConnectionLost));
        e.set("message", "Connection lost during call");
        err.set("error", e);
        return err;
    }

    if (!completed) {
        // Формируем timeout-ошибку вручную
        Json err = Json::object();
        err.set("jsonrpc", "2.0");
        err.set("id", Json(nullptr));
        Json e = Json::object();
        e.set("code", static_cast<int>(JsonRpcErrorCode::CallTimeout));
        e.set("message", "Call timeout");
        err.set("error", e);
        return err;
    }

    return state->result;
}

Json Client::register_client(const std::string& client_id) {
    pimpl_->client_id_ = client_id;
    // Start the event loop if it hasn't been started yet
    pimpl_->start_event_loop_if_needed();
    
    Json params = Json::object();
    params.set("client_id", client_id);
    // Используем синхронный вызов для регистрации — она должна быть надёжной
    Json response = call_sync(make_system_method_name("registerClient"), params);
    if (response.contains("result"))
        LOG_DEVEL("[CLIENT] Registered client: " << client_id);

    return response;
}

Json Client::register_method(const std::string& method, MethodHandler handler) {
    {
        std::lock_guard lock(pimpl_->handlers_mutex_);
        pimpl_->method_handlers_[method] = std::move(handler);
    }
    // Start the event loop if it hasn't been started yet
    pimpl_->start_event_loop_if_needed();
    
    Json params = Json::object();
    params.set("method", method);
    Json response = call_sync(make_system_method_name("registerMethod"), params);
    if (response.contains("result"))
        LOG_DEVEL("[CLIENT] Registered method: " << method);

    return response;
}

void Client::notify(const std::string& method, const Json& params) {
    Json request = Json::object();
    request.set("jsonrpc", "2.0");
    request.set("method", method);
    request.set("params", params);
    // Start the event loop if it hasn't been started yet
    pimpl_->start_event_loop_if_needed();
    pimpl_->send_json(request);
}

Json Client::subscribe_notification(const std::string& event, std::function<void(const Json& params)> callback) {
    Json sub_params = Json::object();
    sub_params.set("event", event);
    Json response = call_sync(make_system_method_name("subscribe"), sub_params);

    if (response.contains("result")) {
        {
            std::lock_guard lock(pimpl_->notification_handlers_mutex_);
            pimpl_->notification_handlers_[event] = std::move(callback);
        }
        LOG_DEVEL("[CLIENT] Subscribed to event: " << event);
    }

    return response;
}

Json Client::unsubscribe_notification(const std::string& event) {
    Json unsub_params = Json::object();
    unsub_params.set("event", event);
    Json response = call_sync(make_system_method_name("unsubscribe"), unsub_params);

    {
        std::lock_guard lock(pimpl_->notification_handlers_mutex_);
        pimpl_->notification_handlers_.erase(event); // Let's clear anyway
    }

    if (response.contains("result"))
        LOG_DEVEL("[CLIENT] Unsubscribed from event: " << event);

    return response;
}

void Client::destroy() {
    if (pimpl_) {
        pimpl_->stop();
    }
}
