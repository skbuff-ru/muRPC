// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
// tests/client_interop_test2.cpp
#include <muRPC/client.hpp>
#include <muRPC/server.hpp>
#include <thread>
#include <iostream>
#include <chrono>
#include <atomic>
#include <future>
using namespace muRPC;

std::atomic<int> notifications_tick1_received{0};
std::atomic<int> notifications_tick2_received{0};

std::promise<void> tick1_done;  // для 4 уведомлений tick1
std::promise<void> tick2_done;  // для 2 уведомлений tick2

int main() {
    const uint16_t TEST_PORT = 8090;
    const int TICK1_COUNT = 4;
    const int TICK2_COUNT = 2;
    auto tick1_future = tick1_done.get_future();
    auto tick2_future = tick2_done.get_future();
    Json resp;

    std::cout << "[TEST] Starting advanced interop test (multi-event pub/sub)..." << std::endl;

    // === Сервер ===
    std::string config = "{\"port\":" + std::to_string(TEST_PORT) + ",\"host\":\"127.0.0.1\"}";
    Server server(config);
    std::cout << "[TEST] Server started" << std::endl;

    // === Клиент A: отправляет два типа уведомлений ===
    muRPC::Json config_a = muRPC::Json::object();
    config_a.set("host", "127.0.0.1");
    config_a.set("port", static_cast<int>(TEST_PORT));
    Client client_a(config_a);

    std::cout << "[CLIENT A] registering..." << std::endl;
    resp = client_a.register_client("client_a");
    if (!resp.contains("result")) {
        std::cout << "[TEST] FAILED at " <<__LINE__<< ": Failed to register client: " << serialize_json(resp["error"]) << std::endl;
        return 1;
    }

    resp = client_a.register_method("echo", [](const Json& params) {
        std::cout << "[CLIENT A] sending echo reply" << std::endl;
        return params;
    });
    if (!resp.contains("result")) {
        std::cout << "[TEST] FAILED at " <<__LINE__<< ": Failed to register method: " << serialize_json(resp["error"]) << std::endl;
        return 1;
    }
    std::cout << "[CLIENT A] ready" << std::endl;

    // Поток отправки уведомлений
    std::thread client_a_worker([&client_a, TICK1_COUNT, TICK2_COUNT]() {
        for (int i = 0; i < std::max(TICK1_COUNT, TICK2_COUNT); ++i) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1000));

            // Отправляем tick1, если ещё не все
            if (i < TICK1_COUNT) {
                Json p1 = Json::object();
                p1.set("seq", i + 1);
                client_a.notify("clock.tick1", p1);
                std::cout << "[CLIENT A] sent clock.tick1 #" << (i + 1) << std::endl;
            }

            // Отправляем tick2, если ещё не все
            if (i < TICK2_COUNT) {
                Json p2 = Json::object();
                p2.set("seq", i + 1);
                client_a.notify("clock.tick2", p2);
                std::cout << "[CLIENT A] sent clock.tick2 #" << (i + 1) << std::endl;
            }
        }
        std::cout << "[CLIENT A] finished sending notifications" << std::endl;
        // Add a delay to ensure all notifications are processed
        std::this_thread::sleep_for(std::chrono::milliseconds(2000));
    });

    // === Клиент B: подписывается на оба события ===
    std::cout << "Starting client B..." << std::endl;
    muRPC::Json config_b = muRPC::Json::object();
    config_b.set("host", "127.0.0.1");
    config_b.set("port", static_cast<int>(TEST_PORT));
    Client client_b(config_b, []() {
        std::cout << "[CLIENT B] Connection lost!" << std::endl;
    });

    resp = client_b.register_client("client_b");
    if (!resp.contains("result")) {
        std::cout << "[TEST] FAILED at " <<__LINE__<< ": Failed to register client: " << serialize_json(resp["error"]) << std::endl;
        return 1;
    }

    resp = client_b.subscribe_notification("clock.tick1", [&](const Json& params) {
        int n = ++notifications_tick1_received;
        std::cout << "[CLIENT B] Got clock.tick1 #" << n << ": " << serialize_json(params) << std::endl;
        if (n == TICK1_COUNT) {
            tick1_done.set_value();
        }
    });
    if (!resp.contains("result")) {
        std::cout << "[TEST] FAILED at " <<__LINE__<< ": Failed to subscribe event: " << serialize_json(resp["error"]) << std::endl;
        return 1;
    }

    resp = client_b.subscribe_notification("clock.tick2", [&](const Json& params) {
        int n = ++notifications_tick2_received;
        std::cout << "[CLIENT B] Got clock.tick2 #" << n << ": " << serialize_json(params) << std::endl;
        if (n == TICK2_COUNT) {
            tick2_done.set_value();
        }
    });
    if (!resp.contains("result")) {
        std::cout << "[TEST] FAILED at " <<__LINE__<< ": Failed to subscribe event: " << serialize_json(resp["error"]) << std::endl;
        return 1;
    }

    // Echo test — асинхронный
    bool echo_ok = false;
    std::cout << "[CLIENT B] Testing echo calls..." << std::endl;
    Json params = Json::array();
    params.set(0, "Hello from B!");
    params.set(1, 42);

    std::promise<Json> echo_promise;
    auto echo_future = echo_promise.get_future();

    client_b.call("echo", params, [&echo_promise](Json response) {
        echo_promise.set_value(std::move(response));
    });

    if (echo_future.wait_for(std::chrono::seconds(20)) == std::future_status::ready) {
        Json echo_response = echo_future.get();
        if (echo_response.contains("error")) {
            std::cout << "[CLIENT B] Echo failed: " << serialize_json(echo_response["error"]) << std::endl;
        } else if (echo_response.contains("result") && echo_response["result"].is_array()) {
            auto r = echo_response["result"];
            if (r.array_size() >= 2 &&
                r[0].get_string() == "Hello from B!" &&
                static_cast<int32_t>(r[1].get_number()) == 42) {
                echo_ok = true;
                std::cout << "[CLIENT B] Echo test PASSED" << std::endl;
            }
        }
    } else {
        std::cout << "[CLIENT B] Echo call timeout" << std::endl;
    }

    // Ждём получения всех tick2 (всего 2)
    std::cout << "[TEST] Waiting for clock.tick2 (" << TICK2_COUNT << " expected)..." << std::endl;
    if (tick2_future.wait_for(std::chrono::seconds(15)) != std::future_status::ready) {
        std::cout << "[TEST] [WARN] Timeout waiting for clock.tick2" << std::endl;
    }

    // === Отписка от clock.tick2 ===
    std::cout << "[CLIENT B] Unsubscribing from 'clock.tick2'..." << std::endl;
    resp = client_b.unsubscribe_notification("clock.tick2");
    if (!resp.contains("result")) {
        std::cout << "[TEST] FAILED at " <<__LINE__<< ": Failed to unsubscribe event: " << serialize_json(resp["error"]) << std::endl;
        return 1;
    }

    // Unsubscribe from non-existing anymore event
    resp = client_b.unsubscribe_notification("clock.tick2");
    if (resp.contains("result")) {
        std::cout << "[TEST] FAILED at " <<__LINE__<< ": Unsubscribe from non-existing event not failed, should fail" << std::endl;
        return 1;
    }

    // Ждём получения всех tick1 (всего 4)
    std::cout << "[TEST] Waiting for clock.tick1 (" << TICK1_COUNT << " expected)..." << std::endl;
    if (tick1_future.wait_for(std::chrono::seconds(15)) != std::future_status::ready) {
        std::cout << "[TEST] [WARN] Timeout waiting for clock.tick1" << std::endl;
    }

    // === Остановка ===
    std::cout << "[TEST] Stopping clients..." << std::endl;
    // деструкторы автоматически вызовутся при выходе из области видимости
    if (client_a_worker.joinable()) client_a_worker.join();
    //server.stop(); // Not necessary

    // === Проверка результатов ===
    int n1 = notifications_tick1_received.load();
    int n2 = notifications_tick2_received.load();

    std::cout << "\n=== Test Summary ===" << std::endl;
    std::cout << "Echo calls:         " << (echo_ok ? "OK" : "FAIL") << std::endl;
    std::cout << "clock.tick1 recv:   " << n1 << " (expected " << TICK1_COUNT << ")" << std::endl;
    std::cout << "clock.tick2 recv:   " << n2 << " (expected " << TICK2_COUNT << ")" << std::endl;

    bool success = echo_ok && (n1 == TICK1_COUNT) && (n2 == TICK2_COUNT);
    if (success) {
        std::cout << "[TEST] PASSED: Multi-event pub/sub with unsubscribe works!" << std::endl;
    } else {
        std::cout << "[TEST] FAILED" << std::endl;
        if (!echo_ok) std::cout << "  - Echo failed" << std::endl;
        if (n1 != TICK1_COUNT) std::cout << "  - tick1: got " << n1 << ", expected " << TICK1_COUNT << std::endl;
        if (n2 != TICK2_COUNT) std::cout << "  - tick2: got " << n2 << ", expected " << TICK2_COUNT << std::endl;
    }

    return success ? 0 : 1;
}
