// tools/mu_busctl.cpp
// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
#include <muRPC/client.hpp>
#include <muRPC/json.hpp>
#include <iostream>
#include <string>
#include <vector>
#include <cstdlib>
#include <stdexcept>
#include <optional>
#include <thread>
#include <chrono>

void print_usage(const char* prog) {
    std::cerr << "Usage:\n"
              << "  " << prog << " [OPTIONS] call <method> [params_json]\n"
              << "  " << prog << " [OPTIONS] list-clients\n"
              << "  " << prog << " [OPTIONS] list-methods <client_id>\n"
              << "  " << prog << " [OPTIONS] list-subscriptions <client_id>\n"
              << "  " << prog << " [OPTIONS] monitor-events <event_name>\n"
              << "\n"
              << "Options:\n"
              << "  --host <host>     Server host (default: 127.0.0.1)\n"
              << "  --port <port>     Server port (default: 8080)\n"
              << "  --client-id <id>  Client identifier (default: auto-generated)\n"
              << "\n"
              << "Examples:\n"
              << "  " << prog << " call ping\n"
              << "  " << prog << " call add '[1,2]'\n"
              << "  " << prog << " --port 8090 list-clients\n"
              << "  " << prog << " --host 192.168.1.10 --port 9000 call echo '{\"msg\":\"hello\"}'\n";
}

muRPC::Json parse_params(const std::string& arg) {
    if (arg.empty()) return muRPC::Json::array();
    try {
        return muRPC::parse_json(arg);
    } catch (const muRPC::JsonParseError& e) {
        throw std::runtime_error("Invalid JSON in params: " + std::string(e.what()));
    }
}

int main(int argc, char* argv[]) {
    std::string host = "127.0.0.1";
    uint16_t port = 8080;
    std::string client_id = "";  // Initialize with empty string to detect if not provided
    int arg_start = 1;

    // Парсим опции --host, --port и --client-id
    while (arg_start < argc) {
        std::string arg = argv[arg_start];
        if (arg == "--host") {
            if (arg_start + 1 >= argc) {
                std::cerr << "Error: --host requires a value\n";
                return 1;
            }
            host = argv[arg_start + 1];
            arg_start += 2;
        } else if (arg == "--port") {
            if (arg_start + 1 >= argc) {
                std::cerr << "Error: --port requires a value\n";
                return 1;
            }
            try {
                int p = std::stoi(argv[arg_start + 1]);
                if (p <= 0 || p > 65535) {
                    throw std::out_of_range("port out of range");
                }
                port = static_cast<uint16_t>(p);
            } catch (...) {
                std::cerr << "Error: invalid port number\n";
                return 1;
            }
            arg_start += 2;
        } else if (arg == "--client-id") {
            if (arg_start + 1 >= argc) {
                std::cerr << "Error: --client-id requires a value\n";
                return 1;
            }
            client_id = argv[arg_start + 1];
            arg_start += 2;
        } else {
            break; // остальные аргументы — команда и параметры
        }
    }

    if (arg_start >= argc) {
        print_usage(argv[0]);
        return 0;
    }

    std::string command = argv[arg_start];
    try {
        std::atomic<bool> connection_ok{true};
        // Create config JSON string
        muRPC::Json config = muRPC::Json::object();
        config.set("host", host);
        config.set("port", static_cast<int>(port));
        config.set("max_message_size", 4*1024*1024);
        muRPC::Client client(config, [&connection_ok]() {
            std::cout << "Connection lost" << std::endl;
            connection_ok.store(false);
        });

        // Register client - use provided client_id or generate a default one
        std::string actual_client_id = client_id.empty() ? "mu_busctl_client" : client_id;
        auto register_resp = client.register_client(actual_client_id);
        if (!register_resp.contains("result")) {
            std::cerr << "Failed to register client: " << muRPC::serialize_json(register_resp["error"]) << std::endl;
            return 1;
        }

        if (command == "call") {
            if (arg_start + 1 >= argc) {
                std::cerr << "Error: 'call' requires method name\n";
                return 1;
            }
            std::string method = argv[arg_start + 1];
            std::string params_str = (arg_start + 2 < argc) ? argv[arg_start + 2] : "";
            auto params = parse_params(params_str);
            auto response = client.call_sync(method, params);
            std::cout << muRPC::serialize_json(response) << std::endl;
            return 0;
        }

        if (command == "list-clients") {
            auto response = client.call_sync(muRPC::make_system_method_name("getClients"));
            if (response.contains("result")) {
                std::cout << muRPC::serialize_json(response["result"]) << std::endl;
            } else {
                std::cerr << "Error: " << muRPC::serialize_json(response) << std::endl;
                return 1;
            }
            return 0;
        }

        if (command == "list-methods") {
            if (arg_start + 1 >= argc) {
                std::cerr << "Error: 'list-methods' requires client_id\n";
                return 1;
            }
            muRPC::Json params = muRPC::Json::object();
            params.set("client_id", std::string(argv[arg_start + 1]));
            auto response = client.call_sync(muRPC::make_system_method_name("getClientMethods"), params);
            if (response.contains("result")) {
                std::cout << muRPC::serialize_json(response["result"]) << std::endl;
            } else {
                std::cerr << "Error: " << muRPC::serialize_json(response) << std::endl;
                return 1;
            }
            return 0;
        }

        if (command == "list-subscriptions") {
            if (arg_start + 1 >= argc) {
                std::cerr << "Error: 'list-subscriptions' requires client_id\n";
                return 1;
            }
            muRPC::Json params = muRPC::Json::object();
            params.set("client_id", std::string(argv[arg_start + 1]));
            auto response = client.call_sync(muRPC::make_system_method_name("getClientSubscriptions"), params);
            if (response.contains("result")) {
                std::cout << muRPC::serialize_json(response["result"]) << std::endl;
            } else {
                std::cerr << "Error: " << muRPC::serialize_json(response) << std::endl;
                return 1;
            }
            return 0;
        }

        if (command == "monitor-events") {
            if (arg_start + 1 >= argc) {
                std::cerr << "Error: 'monitor-events' requires event name\n";
                return 1;
            }
            std::string event_name = argv[arg_start + 1];

            muRPC::Json subscribe_result = client.subscribe_notification(event_name, [event_name](const muRPC::Json& params) {
                std::cout << "[" << event_name << "] " << muRPC::serialize_json(params) << std::endl;
            });

            if (subscribe_result.contains("error")) {
                std::cerr << "Failed to subscribe: " << muRPC::serialize_json(subscribe_result["error"]) << std::endl;
                return 1;
            }

            std::cout << "Monitoring event '" << event_name << "'. Press Ctrl+C to stop." << std::endl;
            while (connection_ok.load()) {
                std::this_thread::sleep_for(std::chrono::seconds(1));
            }

            return 0;
        }

        std::cerr << "Unknown command: " << command << "\n";
        print_usage(argv[0]);
        return 1;

    } catch (const std::exception& e) {
        std::cerr << "Error: " << e.what() << std::endl;
        return 1;
    }
}
