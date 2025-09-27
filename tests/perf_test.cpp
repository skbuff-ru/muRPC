// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
// tests/perf_test.cpp
#include <muRPC/client.hpp>
#include <iostream>
#include <vector>
#include <thread>
#include <chrono>
#include <atomic>
#include <string>
#include <mutex>
#include <condition_variable>
#include <future>
#include <limits>
struct TestConfig {
    std::string host = "127.0.0.1";
    uint16_t port = 8080;
    size_t connections = 100;
    size_t requests_per_conn = 1000;
    size_t payload_size = 0;
    bool validate = false;  // включает парсинг ответа
    bool infinite_mode = false; // для бесконечного теста при --requests 0
    int64_t max_concurrent_per_conn = 10; // максимальное количество одновременных запросов на соединение
};

std::string generate_payload(size_t size) {
    return std::string(size, 'x');
}

// Глобальный барьер для синхронного старта
std::mutex start_mutex;
std::condition_variable start_cv;
bool ready_to_start = false;

struct ConnectionStats {
    std::atomic<size_t> total_requests{0};
    std::atomic<size_t> total_responses{0};
    std::atomic<size_t> total_bytes_sent{0};
    std::atomic<size_t> total_bytes_recv{0};
    std::chrono::steady_clock::time_point start_time;
    std::chrono::steady_clock::time_point end_time;
    std::atomic<bool> success{true};
    std::atomic<bool> should_stop{false};
    std::chrono::steady_clock::time_point last_report_time; // для бесконечного режима
    std::atomic<size_t> consecutive_timeouts{0}; // Track consecutive timeouts
};

void run_connection(TestConfig cfg, size_t conn_id, ConnectionStats& stats) {
    muRPC::Client* client = nullptr;
    bool connection_failed = false;
    muRPC::Json stats_enable_req = muRPC::Json::object();
    stats_enable_req.set("enable", true);

    try {
        // Create config JSON string
        muRPC::Json config = muRPC::Json::object();
        config.set("host", cfg.host);
        config.set("port", static_cast<int>(cfg.port));
        config.set("max_message_size", static_cast<int64_t>(cfg.payload_size + 100)); // +json overhead
        client = new muRPC::Client(config);

        muRPC::Json resp = client->call_sync("rpcbus.setServerStats", stats_enable_req);
        if (!resp.contains("result")) {
            throw std::runtime_error("Can't enable statistic. Response: " + serialize_json(resp["error"]));
        }

        // Генерируем пейлоад один раз для всего соединения
        std::string payload = generate_payload(cfg.payload_size);
   
        // Ждём общего старта
        {
            std::unique_lock<std::mutex> lock(start_mutex);
            start_cv.wait(lock, [] { return ready_to_start; });
        }
    
        stats.start_time = std::chrono::steady_clock::now();
        stats.last_report_time = stats.start_time;
        
        // Process requests sequentially (the original approach but without pre-generating all)
        for (size_t request_counter = 0;
             request_counter < cfg.requests_per_conn || cfg.infinite_mode;
             request_counter++) {
            
            if (stats.should_stop.load()) break;
            
            // Create parameters for current request (no pre-generation)
            muRPC::Json params = muRPC::Json::object();
            params.set("a", static_cast<double>(request_counter));
            params.set("b", static_cast<double>(request_counter + 1));
            params.set("conn_id", (int64_t)conn_id);
            if (!payload.empty()) {
                params.set("payload", payload);
            }

            std::promise<muRPC::Json> prom;
            auto fut = prom.get_future();

            std::shared_ptr<std::promise<muRPC::Json>> prom_ptr = std::make_shared<std::promise<muRPC::Json>>(std::move(prom));
            client->call("add", params, [prom_ptr](muRPC::Json r) {
                prom_ptr->set_value(std::move(r));
            });

            stats.total_requests++;
            
            // Wait for response
            if (fut.wait_for(std::chrono::milliseconds(5000)) != std::future_status::ready) {
                stats.success = false;
                stats.consecutive_timeouts++;
                std::cout << "[perf_test] conn_id=" << conn_id << " request=" << request_counter << " call timeout (consecutive: "
                          << stats.consecutive_timeouts.load() << ")\n";
            
                // If we have too many consecutive timeouts, mark to stop
                if (stats.consecutive_timeouts.load() >= 3) {
                    stats.should_stop.store(true);
                    break;
                }
                
                // Continue with next request in hopes connection recovers
                // Check if we should stop again after timeout
                if (stats.should_stop.load()) break;
                continue;
            } else {
                // Reset consecutive timeout counter on successful response
                stats.consecutive_timeouts.store(0);
            }

            muRPC::Json response = fut.get();

            // Check if response contains an error indicating connection issues
            if (response.contains("error")) {
                stats.success = false;
                std::cout << "[perf_test] conn_id=" << conn_id << " request=" << request_counter << " server error: "
                          << (response["error"].contains("message") ? response["error"]["message"].get_string() : "unknown error") << std::endl;
                // Don't break here yet, as it might be a temporary issue, but track consecutive errors
            }
            
            stats.total_responses++;
            
            // Считаем размеры запроса и ответа (для статистики) - only for successful responses
            // (i.e., responses received from server, even if they contain error messages)
            muRPC::Json req_obj = muRPC::Json::object();
            req_obj.set("jsonrpc", "2.0");
            req_obj.set("method", "add");
            req_obj.set("params", params);
            req_obj.set("id", static_cast<int>(777)); 
            req_obj.set("conn_id", (int64_t)conn_id);
            std::string req_json_str = muRPC::serialize_json(req_obj);
            std::string req_str;
            try {
                req_str.reserve(req_json_str.size() + std::string(muRPC::DEFAULT_MESSAGE_DELIMITER).size());
                req_str.append(req_json_str);
                req_str.append(muRPC::DEFAULT_MESSAGE_DELIMITER);  // Use default for stats calculation
            } catch (const std::length_error& e) {
                req_str = req_json_str + std::string(muRPC::DEFAULT_MESSAGE_DELIMITER);  // fallback approach
            }

            std::string resp_json_str = muRPC::serialize_json(response);
            std::string resp_str;
            try {
                resp_str.reserve(resp_json_str.size() + std::string(muRPC::DEFAULT_MESSAGE_DELIMITER).size());
                resp_str.append(resp_json_str);
                resp_str.append(muRPC::DEFAULT_MESSAGE_DELIMITER);  // Use default for stats calculation
            } catch (const std::length_error& e) {
                resp_str = resp_json_str + std::string(muRPC::DEFAULT_MESSAGE_DELIMITER);  // fallback approach
            }
            stats.total_bytes_sent += req_str.size();
            stats.total_bytes_recv += resp_str.size();
            
            // Check should_stop flag more frequently to exit quickly when needed
            if (stats.should_stop.load()) {
                break;
            }
            
            // Опциональная валидация
            if (cfg.validate) {
                if (response.contains("error")) {
                    stats.success = false;
                    break;
                }
                if (!response.contains("result") || !response["result"].is_number()) {
                    stats.success = false;
                    break;
                }
                if (!payload.empty()) {
                    if (!response.contains("payload") || response["payload"].get_string() != payload) {
                        stats.success = false;
                        break;
                    }
                }
            }
            
            // In infinite mode, yield occasionally to prevent overwhelming the server
            if (cfg.infinite_mode && request_counter % 100 == 0) {
                std::this_thread::sleep_for(std::chrono::milliseconds(10));
                
                // Check if this connection should stop due to failures
                if (stats.should_stop.load()) {
                    break;
                }
            }
            
            // Check should_stop flag more frequently to exit quickly when needed
            if (stats.should_stop.load()) {
                break;
            }
        }

        stats.end_time = std::chrono::steady_clock::now();

    } catch (const std::exception& e) {
        stats.success = false;
        connection_failed = true;
        std::cout << "[perf_test] Connection failed for conn_id=" << conn_id << ", error: " << e.what() << std::endl;
        // Mark to stop other operations in the connection
        stats.should_stop.store(true);
    }

    if (client) {
        delete client;
        client = nullptr;
    }

    // If connection failed at the start, we should still set the start and end times to be valid
    if (connection_failed) {
        stats.start_time = std::chrono::steady_clock::now();
        stats.end_time = stats.start_time;
    }
}

int main(int argc, char* argv[]) {
    TestConfig cfg;

    // Print help if no arguments provided or if --help is specified
    if (argc == 1) {
        std::cout << "muRPC Performance Test (perf_test) - Command Line Options\n";
        std::cout << "========================================================\n";
        std::cout << "\n";
        std::cout << "Usage: ./perf_test [OPTIONS]\n";
        std::cout << "\n";
        std::cout << "Options:\n";
        std::cout << "  --connections N          Number of concurrent connections (default: 100)\n";
        std::cout << "  --requests N             Number of requests per connection (default: 1000)\n";
        std::cout << "                           Use 0 for infinite mode\n";
        std::cout << "  --payload-size N         Size of payload in bytes (default: 0)\n";
        std::cout << "  --validate               Enable response validation (default: disabled)\n";
        std::cout << "  --host HOST              Server hostname (default: 127.0.0.1)\n";
        std::cout << "  --port PORT              Server port number (default: 8080)\n";
        std::cout << "  --concurrent N           Max concurrent requests per connection (default: 10)\n";
        std::cout << "  --help                   Print this help message\n";
        std::cout << "\n";
        std::cout << "Examples:\n";
        std::cout << "  # Show this help information\n";
        std::cout << "  ./perf_test\n";
        std::cout << "\n";
        std::cout << "  # Basic test with defaults (100 connections, 1000 requests each)\n";
        std::cout << "  ./perf_test --connections 100 --requests 1000\n";
        std::cout << "\n";
        std::cout << "  # Test with 50 connections and 2000 requests per connection\n";
        std::cout << "  ./perf_test --connections 50 --requests 2000\n";
        std::cout << "\n";
        std::cout << "  # Test with large payloads (1KB each)\n";
        std::cout << "  ./perf_test --payload-size 1024\n";
        std::cout << "\n";
        std::cout << "  # Test with validation enabled\n";
        std::cout << "  ./perf_test --validate\n";
        std::cout << "\n";
        std::cout << "  # Test against a specific server\n";
        std::cout << "  ./perf_test --host example.com --port 9090\n";
        std::cout << "\n";
        std::cout << "  # Infinite test (requires manual termination with Ctrl+C)\n";
        std::cout << "  ./perf_test --requests 0\n";
        std::cout << "\n";
        std::cout << "Note: A server must be running at the specified host:port for the test to work.\n";
        return 0;
    }

    // Check for help option separately
    for (int i = 1; i < argc; ++i) {
        if (std::string(argv[i]) == "--help") {
            std::cout << "muRPC Performance Test (perf_test) - Command Line Options\n";
            std::cout << "========================================================\n";
            std::cout << "\n";
            std::cout << "Usage: ./perf_test [OPTIONS]\n";
            std::cout << "\n";
            std::cout << "Options:\n";
            std::cout << "  --connections N          Number of concurrent connections (default: 100)\n";
            std::cout << "  --requests N             Number of requests per connection (default: 1000)\n";
            std::cout << "                           Use 0 for infinite mode\n";
            std::cout << "  --payload-size N         Size of payload in bytes (default: 0)\n";
            std::cout << "  --validate               Enable response validation (default: disabled)\n";
            std::cout << "  --host HOST              Server hostname (default: 127.0.0.1)\n";
            std::cout << "  --port PORT              Server port number (default: 8080)\n";
            std::cout << "  --concurrent N           Max concurrent requests per connection (default: 10)\n";
            std::cout << "  --help                   Print this help message\n";
            std::cout << "\n";
            std::cout << "Examples:\n";
            std::cout << "  # Show this help information\n";
            std::cout << "  ./perf_test\n";
            std::cout << "\n";
            std::cout << "  # Basic test with defaults (100 connections, 1000 requests each)\n";
            std::cout << "  ./perf_test --connections 100 --requests 1000\n";
            std::cout << "\n";
            std::cout << "  # Test with 50 connections and 2000 requests per connection\n";
            std::cout << "  ./perf_test --connections 50 --requests 2000\n";
            std::cout << "\n";
            std::cout << "  # Test with large payloads (1KB each)\n";
            std::cout << "  ./perf_test --payload-size 1024\n";
            std::cout << "\n";
            std::cout << "  # Test with validation enabled\n";
            std::cout << "  ./perf_test --validate\n";
            std::cout << "\n";
            std::cout << "  # Test against a specific server\n";
            std::cout << "  ./perf_test --host example.com --port 9090\n";
            std::cout << "\n";
            std::cout << "  # Infinite test (requires manual termination with Ctrl+C)\n";
            std::cout << "  ./perf_test --requests 0\n";
            std::cout << "\n";
            std::cout << "Note: A server must be running at the specified host:port for the test to work.\n";
            return 0;
        }
    }

    for (int i = 1; i < argc; ++i) {
        if (std::string(argv[i]) == "--connections") {
            cfg.connections = std::stoul(argv[++i]);
        } else if (std::string(argv[i]) == "--requests") {
            cfg.requests_per_conn = std::stoul(argv[++i]);
            if (cfg.requests_per_conn == 0) {
                cfg.infinite_mode = true;
            }
        } else if (std::string(argv[i]) == "--payload-size") {
            cfg.payload_size = std::stoul(argv[++i]);
        } else if (std::string(argv[i]) == "--validate") {
            cfg.validate = true;
        } else if (std::string(argv[i]) == "--host") {
            cfg.host = argv[++i];
        } else if (std::string(argv[i]) == "--port") {
            cfg.port = (uint16_t)std::stoul(argv[++i]);
        } else if (std::string(argv[i]) == "--concurrent") {
            cfg.max_concurrent_per_conn = std::stol(argv[++i]);
        }
    }
    
    std::cout << "[perf_test] WARNING: This test requires external server" << std::endl;

    if (cfg.infinite_mode) {
        std::cout << "muRPC Performance Test (INFINITE MODE)\n";
    } else {
        std::cout << "muRPC Performance Test (using async muRPC::Client)\n";
    }
    std::cout << "   Target: " << cfg.host << ":" << cfg.port << "\n";
    std::cout << "   Connections: " << cfg.connections << "\n";
    std::cout << "   Requests per connection: " << (cfg.infinite_mode ? "INFINITE" : std::to_string(cfg.requests_per_conn)) << "\n";
    std::cout << "   Payload size: " << cfg.payload_size << " bytes\n";
    std::cout << "   Validation: " << (cfg.validate ? "enabled" : "disabled") << "\n";
    std::cout << "   Total requests: " << (cfg.infinite_mode ? "INFINITE" : std::to_string(cfg.connections * cfg.requests_per_conn)) << "\n";

    std::cout << "Checking if server is running at " << cfg.host << ":" << cfg.port << "..." << std::endl;

    try {
        muRPC::Json config = muRPC::Json::object();
        config.set("host", cfg.host);
        config.set("port", static_cast<int>(cfg.port));
        
        muRPC::Client test_client(config);
        std::promise<muRPC::Json> test_prom;
        auto test_fut = test_prom.get_future();

        muRPC::Json params = muRPC::Json::object();
        params.set("a", 3);
        params.set("b", 4);

        std::shared_ptr<std::promise<muRPC::Json>> test_prom_ptr = std::make_shared<std::promise<muRPC::Json>>(std::move(test_prom));
        test_client.call("add", params, [test_prom_ptr](muRPC::Json r) {
            test_prom_ptr->set_value(std::move(r));
        });

        if (test_fut.wait_for(std::chrono::milliseconds(1000)) != std::future_status::ready) { // 1 second timeout
            std::cout << "[perf_test] ERROR: Server does not appear to be running at "
                      << cfg.host << ":" << cfg.port << std::endl;
            std::cout << "[perf_test] Exiting test early as no server is available." << std::endl;
            return 1; // Exit early if server is not running
        }
 
        // If we got a response, the server is running, so continue with the test
        std::cout << "Server is available, starting performance test..." << std::endl;
    } catch (const std::exception& e) {
        std::cout << "[perf_test] ERROR: Could not connect to server at "
                  << cfg.host << ":" << cfg.port << ", error: " << e.what() << std::endl;
        std::cout << "[perf_test] Exiting test early as no server is available." << std::endl;
        return 1; // Exit early if server is not running
    }

    // Запуск потоков
    std::vector<std::thread> threads;
    std::vector<ConnectionStats> all_stats(cfg.connections);

    for (size_t i = 0; i < cfg.connections; ++i) {
        threads.emplace_back(run_connection, cfg, i, std::ref(all_stats[i]));
    }

    // Сигнал всем потокам стартовать одновременно
    {
        std::lock_guard<std::mutex> lock(start_mutex);
        ready_to_start = true;
    }
    start_cv.notify_all();

    if (cfg.infinite_mode) {
        std::cout << "Running infinite test... Press Ctrl+C to stop\n";
        auto start_global = std::chrono::steady_clock::now();
        
        // В бесконечном режиме выводим статистику каждые 10 секунд
        auto last_report_time = start_global;
        size_t prev_resp = 0, prev_bytes_sent = 0, prev_bytes_recv = 0;
        bool should_continue = true;
        while (should_continue) {
            std::this_thread::sleep_for(std::chrono::seconds(10));
            
            auto now = std::chrono::steady_clock::now();
            auto total_duration_sec = std::chrono::duration<double>(now - start_global).count();
            auto interval_duration_sec = std::chrono::duration<double>(now - last_report_time).count();
            
            size_t total_resp = 0, total_bytes_sent = 0, total_bytes_recv = 0;
            size_t active_connections = 0;
            for (const auto& s : all_stats) {
                if (!s.should_stop.load()) {
                    active_connections++;
                }
                total_resp += s.total_responses.load();
                total_bytes_sent += s.total_bytes_sent.load();
                total_bytes_recv += s.total_bytes_recv.load();
            }
            
            size_t interval_resp = total_resp - prev_resp;
            size_t interval_bytes_sent = total_bytes_sent - prev_bytes_sent;
            size_t interval_bytes_recv = total_bytes_recv - prev_bytes_recv;
            
            prev_resp = total_resp;
            prev_bytes_sent = total_bytes_sent;
            prev_bytes_recv = total_bytes_recv;
            
            double rps = (double)interval_resp / interval_duration_sec;
            std::cout << "=== GLOBAL STATS ===\n";
            std::cout << "Total duration: " << total_duration_sec << " s\n";
            std::cout << "Global RPS: " << rps << "\n";
            std::cout << "Total responses: " << total_resp << "\n";
            std::cout << "Active connections: " << active_connections << "/" << cfg.connections << "\n";
            std::cout << "Sent: " << ((double)interval_bytes_sent * 8.0) / (interval_duration_sec * 1e6) << " Mbps\n";
            std::cout << "Recv: " << ((double)interval_bytes_recv * 8.0) / (interval_duration_sec * 1e6) << " Mbps\n";
            std::cout << "===================\n" << std::endl;
            
            last_report_time = now;
            
            // If all connections have stopped, exit the test
            if (active_connections == 0) {
                std::cout << "[perf_test] All connections failed, exiting test\n";
                should_continue = false;
            }
        }
        
        // Stop all connections gracefully
        for (auto& stat : all_stats) {
            stat.should_stop.store(true);
        }
        
        // Join all threads to prevent exception on exit
        for (auto& t : threads) {
            if (t.joinable()) {
                t.join();
            }
        }
    } else {
        auto start_global = std::chrono::steady_clock::now();
        for (auto& t : threads) {
            if (t.joinable()) t.join();
        }
        auto end_global = std::chrono::steady_clock::now();

        // Агрегация результатов
        size_t total_req = 0, total_resp = 0, total_bytes_sent = 0, total_bytes_recv = 0;
        bool all_ok = true;
        double min_latency_ms = std::numeric_limits<double>::max(), max_latency_ms = 0;
        bool has_valid_latency = false;

        for (const auto& s : all_stats) {
            if (!s.success.load()) all_ok = false;
            total_req += s.total_requests.load();
            total_resp += s.total_responses.load();
            total_bytes_sent += s.total_bytes_sent.load();
            total_bytes_recv += s.total_bytes_recv.load();
            if (s.total_responses.load() > 0) {
                auto dur = std::chrono::duration<double, std::milli>(s.end_time - s.start_time);
                double latency = dur.count() / (double)s.total_responses.load();  // Use responses instead of requests
                min_latency_ms = std::min(min_latency_ms, latency);
                max_latency_ms = std::max(max_latency_ms, latency);
                has_valid_latency = true;
            }
        }

        // Check if all connections failed due to connection issues (server not running)
        if (total_resp == 0) {
            // Check if the connections failed to establish in the first place
            bool all_connection_failed = true;
            for (const auto& s : all_stats) {
                if (s.total_requests.load() > 0) {
                    all_connection_failed = false;
                    break;
                }
            }

            if (all_connection_failed) {
                std::cout << "[perf_test] ERROR: All connections failed to establish. Is the server running at "
                         << cfg.host << ":" << cfg.port << "?\n";
                return 1;
            }

            // Even if connections were established, if we get no responses to our requests,
            // it could mean there's no server running properly
            std::cout << "[perf_test] WARNING: Connections established but no responses received. Is the server running at "
                     << cfg.host << ":" << cfg.port << " and properly configured?\n";
        }

        double total_duration_sec = std::chrono::duration<double>(end_global - start_global).count();
        double rps = (double)total_resp / total_duration_sec;
        double mbps_sent = ((double)total_bytes_sent * 8.0) / (total_duration_sec * 1e6);
        double mbps_recv = ((double)total_bytes_recv * 8.0) / (total_duration_sec * 1e6);

        std::cout << "Total duration: " << total_duration_sec << " s\n";
        std::cout << "Requests per second (RPS): " << static_cast<size_t>(rps) << "\n";
        std::cout << "Sent: " << mbps_sent << " Mbps\n";
        std::cout << "Recv: " << mbps_recv << " Mbps\n";
        if (has_valid_latency) {
            std::cout << "Latency per request: min=" << min_latency_ms << " ms, max=" << max_latency_ms << " ms\n";
        } else {
            std::cout << "Latency per request: min=0 ms, max=0 ms (no valid measurements)\n";
        }
        std::cout << "Total requests: " << total_req << ", responses: " << total_resp << "\n";
        std::cout << "[perf-test] " << (all_ok ? "PASSED" : "FAILED") << "\n";

        return all_ok ? 0 : 1;
    }
}
