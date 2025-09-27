// examples/server.cpp
// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
#include <muRPC/server.hpp>
#include <cepoll.h>
#include <iostream>
#include <cstdlib>
#include <exception>
#include <fstream>
#include <thread>
#include <chrono>
#include <unistd.h>  // for getpid()
#include <signal.h>  // for signal handling
#include <atomic>
#include <map>

// Include internal stats header for advanced stats functionality
#include "../src/stats.hpp"

// Global atomic flag for graceful shutdown
std::atomic<bool> g_shutdown_requested{false};

// Signal handler for SIGINT (Ctrl+C) and SIGTERM
void signal_handler(int signal) {
    std::cout << "\nReceived signal " << signal << ", requesting shutdown..." << std::endl;
    g_shutdown_requested = true;
}

muRPC::Json load_config(const std::string& path) {
    std::ifstream f(path);
    if (!f.is_open()) {
        throw std::runtime_error("Cannot open config: " + path);
    }
    std::string content((std::istreambuf_iterator<char>(f)), std::istreambuf_iterator<char>());
    return muRPC::parse_json(content);
}

void write_pid_file(const std::string& pid_file) {
    std::ofstream pid_stream(pid_file);
    if (!pid_stream.is_open()) {
        throw std::runtime_error("Cannot write PID file: " + pid_file);
    }
    pid_stream << getpid() << std::endl;
    pid_stream.close();
}

int main(int argc, char* argv[]) {
    std::string config_file;
    std::string pid_file;
    
    // Parse command line arguments
    for (int i = 1; i < argc; i++) {
        std::string arg = argv[i];
        if (arg == "--config" || arg == "-c") {
            if (i + 1 < argc) {
                config_file = argv[++i];
            } else {
                std::cerr << "Error: --config option requires a file path\n";
                return 1;
            }
        } else if (arg == "--pidfile" || arg == "-p") {
            if (i + 1 < argc) {
                pid_file = argv[++i];
            } else {
                std::cerr << "Error: --pidfile option requires a file path\n";
                return 1;
            }
        } else {
            std::cerr << "Unknown option: " << arg << "\n";
            std::cerr << "Usage: " << argv[0] << " [--config|-c config_file] [--pidfile|-p pid_file]\n";
            return 1;
        }
    }

    muRPC::Json config;

    if (!config_file.empty()) {
	try {
	    config = load_config(config_file);
	    std::cout << "Loaded config from " << config_file << "\n";
	    std::cout << "Server starting on " << config["host"].get_string() << ":" << static_cast<int>(config["port"].get_number()) << "\n";
	} catch (const std::exception& e) {
	    std::cerr << "Error: " << e.what() << "\n";
	    return 1;
	}
    } else {
	// fallback: default config
	config = muRPC::Json::object();
	config.set("port", 8080);
	config.set("host", "0.0.0.0");
	config.set("keepalive_timeout_ms", 5000);
        std::cout << "Server starting on :8080\n";
    }
    
    // Write PID to file if specified
    if (!pid_file.empty()) {
        write_pid_file(pid_file);
        std::cout << "PID written to " << pid_file << "\n";
    }

    try {
        // Convert the config Json object to string and pass to the new constructor
        muRPC::Server server(config.dump());

        server.register_method("add", [](const muRPC::Json& request) {
            const auto& params = request["params"];
            double a, b;
            if (params.is_array()) {
                a = params[0].get_number();
                b = params[1].get_number();
            } else {
                a = params["a"].get_number();
                b = params["b"].get_number();
            }
            muRPC::Json response = muRPC::Json::object();
            response.set("jsonrpc", "2.0");
            response.set("result", a + b);
            response.set("id", request["id"]);
            if (params.is_object() && params.contains("payload")) {
                response.set("payload", params["payload"]);
            }
            return response;
        });

        server.register_method("get_server_stats", [&](const muRPC::Json& request) {
            auto snapshot = muRPC::get_stats_snapshot();
            muRPC::Json result = muRPC::Json::object();

            result.set("current_connections", static_cast<int>(snapshot.current_connections));
            result.set("total_connected", static_cast<int>(snapshot.total_connected));
            result.set("total_disconnected", static_cast<int>(snapshot.total_disconnected));

            // === Статистика по клиентам ===
            auto client_stats_snapshot = muRPC::get_client_stats_registry().snapshot();
            muRPC::Json client_stats_obj = muRPC::Json::object();

            for (const auto& [client_id, stats] : client_stats_snapshot) {
                muRPC::Json entry = muRPC::Json::object();

                entry.set("rx_requests_count", static_cast<int64_t>(stats.rx_requests_count));
                entry.set("rx_requests_bytes", static_cast<int64_t>(stats.rx_requests_bytes));
                entry.set("rx_responses_count", static_cast<int64_t>(stats.rx_responses_count));
                entry.set("rx_responses_bytes", static_cast<int64_t>(stats.rx_responses_bytes));
                entry.set("rx_errors_count", static_cast<int64_t>(stats.rx_errors_count));
                entry.set("rx_errors_bytes", static_cast<int64_t>(stats.rx_errors_bytes));
                entry.set("rx_notifications_count", static_cast<int64_t>(stats.rx_notifications_count));
                entry.set("rx_notifications_bytes", static_cast<int64_t>(stats.rx_notifications_bytes));

                entry.set("tx_requests_count", static_cast<int64_t>(stats.tx_requests_count));
                entry.set("tx_requests_bytes", static_cast<int64_t>(stats.tx_requests_bytes));
                entry.set("tx_responses_count", static_cast<int64_t>(stats.tx_responses_count));
                entry.set("tx_responses_bytes", static_cast<int64_t>(stats.tx_responses_bytes));
                entry.set("tx_errors_count", static_cast<int64_t>(stats.tx_errors_count));
                entry.set("tx_errors_bytes", static_cast<int64_t>(stats.tx_errors_bytes));
                entry.set("tx_notifications_count", static_cast<int64_t>(stats.tx_notifications_count));
                entry.set("tx_notifications_bytes", static_cast<int64_t>(stats.tx_notifications_bytes));

                client_stats_obj.set(client_id, entry);
            }

            result.set("client_stats", client_stats_obj);

            muRPC::Json resp = muRPC::Json::object();
            resp.set("jsonrpc", "2.0");
            resp.set("result", result);
            resp.set("id", request["id"]);
            return resp;
        });

        // === Сброс статистики ===
        server.register_method("reset_server_stats", [&](const muRPC::Json& request) {
            muRPC::Json params = request.contains("params") ? request["params"] : muRPC::Json::object();
            auto& registry = muRPC::get_client_stats_registry();
            if (params.contains("client_id")) {
                std::string cid = params["client_id"].get_string();
                registry.reset_client_stats(cid);
            } else if (params.contains("all") && params["all"].get_boolean()) {
                registry.reset_all_stats();
            } else {
                // Сбросить всё по умолчанию? или ошибка?
                muRPC::Json err = muRPC::Json::object();
                err.set("jsonrpc", "2.0");
                err.set("id", request["id"]);
                muRPC::Json e = muRPC::Json::object();
                e.set("code", -32602);
                e.set("message", "Missing 'client_id' or 'all=true' in params");
                err.set("error", e);
                return err;
            }
            muRPC::Json resp = muRPC::Json::object();
            resp.set("jsonrpc", "2.0");
            resp.set("result", muRPC::Json::object());
            resp.set("id", request["id"]);
            return resp;
        });

#ifdef MURPC_WITH_ECHO_METHOD
        // Register the "echo" method required for keepalive race condition testing
        server.register_method("echo", [](const muRPC::Json& request) {
            muRPC::Json response = muRPC::Json::object();
            response.set("jsonrpc", "2.0");
            if (request.contains("id")) {
                response.set("id", request["id"]);
            }
            if (request.contains("params") && request["params"].contains("message")) {
                response.set("result", request["params"]["message"].get_string());
            } else {
                response.set("result", "echo");
            }
            return response;
        });
#endif

        // Server starts automatically, so we poll until shutdown is requested
        std::cout << "Server started. Press Ctrl+C to stop." << std::endl;
        
        // Register signal handlers after server starts
        signal(SIGINT, signal_handler);
        signal(SIGTERM, signal_handler);
        std::cout << "Signal handlers registered (PID: " << getpid() << ")" << std::endl;
        
        // Poll until shutdown is requested
        while (!g_shutdown_requested) {
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
        
        std::cout << "Shutting down server..." << std::endl;
        server.stop();

    } catch (const std::exception& e) {
        std::cerr << "Server failed to start: " << e.what() << "\n";
        // Remove PID file if it was created
        if (!pid_file.empty()) {
            std::remove(pid_file.c_str());
        }
        return 1;
    } catch (...) {
        std::cerr << "Unknown error during server startup.\n";
        // Remove PID file if it was created
        if (!pid_file.empty()) {
            std::remove(pid_file.c_str());
        }
        return 1;
    }

    // Remove PID file when server exits normally
    if (!pid_file.empty()) {
        std::remove(pid_file.c_str());
    }
    
    return 0;
}
