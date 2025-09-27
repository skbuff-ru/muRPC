// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
// tests/client_interop_perf.cpp
#include <muRPC/client.hpp>
#include <muRPC/server.hpp>
#include <thread>
#include <iostream>
#include <chrono>
#include <atomic>
#include <vector>
#include <string>
#include <future>
using namespace muRPC;

int main() {
    const uint16_t TEST_PORT = 8091; // отличный от обычного порт
    const size_t PAYLOAD_SIZE = 1300;
    const size_t TEST_DURATION_SEC = 10;
    Json resp;

    unsigned int num_threads = std::thread::hardware_concurrency();
    if (num_threads == 0) num_threads = 4;

    std::cout << "[TEST] client_interop_perf: " << TEST_DURATION_SEC << " sec, "
              << PAYLOAD_SIZE << "B payload, "
              << num_threads << " worker threads\n";

    // === Сервер ===
    // Create config JSON as string
    std::string config = "{\"port\":" + std::to_string(TEST_PORT) + ",\"host\":\"127.0.0.1\"}";
    Server server(config);

    std::cout << "[TEST] client_interop_perf: testing...\n";
    // === Клиент A: echo-сервер ===
    muRPC::Json client_a_config = muRPC::Json::object();
    client_a_config.set("host", "127.0.0.1");
    client_a_config.set("port", static_cast<int>(TEST_PORT));
    auto client_a = std::make_shared<Client>(client_a_config);

    resp = client_a->register_client("client_a");
    if (!resp.contains("result")) {
        std::cout << "[TEST] FAILED at " <<__LINE__<< ": Failed to register client: " << serialize_json(resp["error"]) << std::endl;
        return 1;
    }
    resp = client_a->register_method("echo", [](const Json& params) {
        return params;
    });
    if (!resp.contains("result")) {
        std::cout << "[TEST] FAILED at " <<__LINE__<< ": Failed to register method: " << serialize_json(resp["error"]) << std::endl;
        return 1;
    }

    // === Многопоточный клиент B ===
    std::atomic<uint64_t> total_calls{0};
    std::atomic<uint64_t> total_bytes{0};
    std::vector<std::thread> workers;
    const std::string payload_str(PAYLOAD_SIZE, 'x');

    auto start_time = std::chrono::steady_clock::now();
    auto end_time = start_time + std::chrono::seconds(TEST_DURATION_SEC);

    for (unsigned int i = 0; i < num_threads; ++i) {
        workers.emplace_back([&, i]() {
            Json worker_resp;

            muRPC::Json worker_config = muRPC::Json::object();
            worker_config.set("host", "127.0.0.1");
            worker_config.set("port", static_cast<int>(TEST_PORT));
            Client client(worker_config);
            worker_resp = client.register_client("client_b_" + std::to_string(i));
            if (!worker_resp.contains("result")) {
                std::cout << "[TEST] FAILED at " <<__LINE__<< ": Failed to register client: " << serialize_json(worker_resp["error"]) << std::endl;
                return;
            }

            Json params = Json::array();
            params.set(0, "Hello from B!");
            params.set(1, static_cast<int>(i));
            params.set(2, payload_str);

            while (std::chrono::steady_clock::now() < end_time) {
                std::promise<Json> prom;
                auto fut = prom.get_future();

                client.call("echo", params, [&prom](Json r) {
                    prom.set_value(std::move(r));
                });

                if (fut.wait_for(std::chrono::seconds(5)) == std::future_status::ready) {
                    Json response = fut.get();
                    if (response.contains("result")) {
                        ++total_calls;
                        std::string req_json = serialize_json(params);
                        std::string resp_json = serialize_json(response["result"]);
                        total_bytes += req_json.size() + resp_json.size() + 200;
                    }
                } else {
                    // Таймаут — прерываем поток
                    break;
                }
            }
        });
    }

    // Ждём все потоки
    for (auto& t : workers) {
        if (t.joinable()) t.join();
    }
    server.stop();

    // === Вывод результатов ===
    double duration_sec = static_cast<double>(TEST_DURATION_SEC);
    double rps = static_cast<double>(total_calls.load()) / duration_sec;
    double mbps = (static_cast<double>(total_bytes.load()) * 8.0) / (duration_sec * 1e6);

    std::cout << "=== muRPC Inter-Client Performance Test ===\n";
    std::cout << "Duration:        " << TEST_DURATION_SEC << " seconds\n";
    std::cout << "Workers:         " << num_threads << "\n";
    std::cout << "Total calls:     " << total_calls.load() << "\n";
    std::cout << "RPS:             " << static_cast<size_t>(rps) << " calls/sec\n";
    std::cout << "Throughput:      " << mbps << " Mbps\n";
    if (total_calls > 0) {
        size_t avg_msg_size = total_bytes.load() / total_calls.load();
        std::cout << "Avg msg size:    " << avg_msg_size << " bytes\n";
    }
    std::cout << "(Includes request + response + JSON-RPC overhead)\n";
    std::cout << "============================================\n";

    return 0;
}
