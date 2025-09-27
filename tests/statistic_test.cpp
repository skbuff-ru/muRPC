// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
// tests/statistic_test.cpp
#include <muRPC/client.hpp>
#include <muRPC/server.hpp>
#include <thread>
#include <iostream>
#include <chrono>
#include <cassert>

using namespace muRPC;

int64_t get_int64(const Json& obj, const std::string& key)
{
    if (!obj.contains(key)) return -1;
    return static_cast<int64_t>(obj[key].get_number());
}

bool check_stat_field(const Json& stats, const std::string& client_id,
                      const std::string& field, int64_t expected)
{
    if (!stats.contains(client_id)) {
        std::cout << "[STAT] ERROR: Client '" << client_id << "' not found.\n";
        return false;
    }
    auto client_obj = stats[client_id];
    if (!client_obj.contains(field)) {
        std::cout << "[STAT] ERROR: Field '" << field << "' missing for " << client_id << "\n";
        return false;
    }
    int64_t actual = get_int64(client_obj, field);
    if (actual != expected) {
        std::cout << "[STAT] ERROR: " << client_id << "/" << field
                  << ": expected=" << expected << ", actual=" << actual << "\n";
        return false;
    }
    return true;
}

bool has_client_in_stat(const Json& stats, const std::string& client_id) {
    return stats.contains(client_id);
}

int main()
{
    const uint16_t TEST_PORT = 8080;
    Json resp;
    std::atomic<int> notification_counter{0};

    Json reset_all = Json::object();
    reset_all.set("all", true);

    Json stats_enable_req = Json::object();
    stats_enable_req.set("enable", true);
    Json stats_disable_req = Json::object();
    stats_disable_req.set("enable", false);

    std::cout << "[TEST] WARNING: This test requires external server" << std::endl;
    std::cout << "[TEST] Starting statistic_test (multi-client, bytes, reset)..." << std::endl;

/* Should use examples/muRPC-server
    muRPC::Json server_config = muRPC::Json::object();
    server_config.set("port", static_cast<int>(TEST_PORT));
    server_config.set("host", "127.0.0.1");
    Server server(server_config);
    std::cout << "[TEST] Server started" << std::endl;
*/

    muRPC::Json config = muRPC::Json::object();
    config.set("host", "127.0.0.1");
    config.set("port", static_cast<int>(TEST_PORT));

    // === Клиент A: владелец методов echo1, echo2. Подписчик event_from_client_b ===
    Client client_a(config);

    // === Сброс ВСЕЙ старой статистики, чтобы считать с начала ===
    resp = client_a.call_sync("reset_server_stats", reset_all);
    if (!resp.contains("result")) {
        std::cout << "[TEST] FAILED at " <<__LINE__<< ": Response error: " << serialize_json(resp["error"]) << std::endl;
        return 1;
    }

    resp = client_a.register_client("client_a");
    if (!resp.contains("result")) {
        std::cout << "[TEST] FAILED at " <<__LINE__<< ": Response error: " << serialize_json(resp["error"]) << std::endl;
        return 1;
    }

    resp = client_a.call_sync("rpcbus.setServerStats", stats_enable_req);
    if (!resp.contains("result")) {
        std::cout << "[TEST] FAILED at " <<__LINE__<< ": Response error: " << serialize_json(resp["error"]) << std::endl;
        return 1;
    }

    resp = client_a.register_method("echo1", [](const Json& p) {
        Json result = p;
        result.set("data", std::string(400, '1'));
        return result;
    });
    if (!resp.contains("result")) {
        std::cout << "[TEST] FAILED at " <<__LINE__<< ": Response error: " << serialize_json(resp["error"]) << std::endl;
        return 1;
    }

    resp = client_a.register_method("echo2", [](const Json& p) {
        return p;
    });
    if (!resp.contains("result")) {
        std::cout << "[TEST] FAILED at " <<__LINE__<< ": Response error: " << serialize_json(resp["error"]) << std::endl;
        return 1;
    }

    resp = client_a.subscribe_notification("event_from_client_b", [&notification_counter](const Json& p) {
        (void)p;
        notification_counter.fetch_add(1);
    });
    if (!resp.contains("result")) {
        std::cout << "[TEST] FAILED at " <<__LINE__<< ": Response error: " << serialize_json(resp["error"]) << std::endl;
        return 1;
    }

    // === Клиент B: вызывает echo1, echo2 и echo_non_existing ===
    Client client_b(config);
    resp = client_b.register_client("client_b");
    if (!resp.contains("result")) {
        std::cout << "[TEST] FAILED at " <<__LINE__<< ": Response error: " << serialize_json(resp["error"]) << std::endl;
        return 1;
    }

    resp = client_b.call_sync("rpcbus.setServerStats", stats_enable_req);
    if (!resp.contains("result")) {
        std::cout << "[TEST] FAILED at " <<__LINE__<< ": Response error: " << serialize_json(resp["error"]) << std::endl;
        return 1;
    }

    // === Клиент C: вызывает echo1. Подписчик event_from_client_b ===
    Client client_c(config);
    resp = client_c.register_client("client_c");
    if (!resp.contains("result")) {
        std::cout << "[TEST] FAILED at " <<__LINE__<< ": Response error: " << serialize_json(resp["error"]) << std::endl;
        return 1;
    }

    resp = client_c.call_sync("rpcbus.setServerStats", stats_enable_req);
    if (!resp.contains("result")) {
        std::cout << "[TEST] FAILED at " <<__LINE__<< ": Response error: " << serialize_json(resp["error"]) << std::endl;
        return 1;
    }

    resp = client_c.subscribe_notification("event_from_client_b", [&notification_counter](const Json& p) {
        (void)p;
        notification_counter.fetch_add(1);
    });
    if (!resp.contains("result")) {
        std::cout << "[TEST] FAILED at " <<__LINE__<< ": Response error: " << serialize_json(resp["error"]) << std::endl;
        return 1;
    }

    // --- Уведомления: ---

    // client_b -> event_from_client_b
    Json event1 = Json::object();
    event1.set("data", std::string(70, 'e'));
    client_b.notify("event_from_client_b", event1);

    // --- Вызовы: ---

    // client_b -> echo1 (3 вызова)
    for (int i = 0; i < 3; ++i) {
        Json params = Json::array();
        params.set(0, "msg_b_" + std::to_string(i));
        resp = client_b.call_sync("echo1", params);
        if (!resp.contains("result")) {
            std::cout << "[TEST] FAILED at " <<__LINE__<< ": Response error: " << serialize_json(resp["error"]) << std::endl;
            return 1;
        }
    }

    // client_c -> echo1 (2 вызова)
    for (int i = 0; i < 2; ++i) {
        Json params = Json::array();
        params.set(0, "msg_c_" + std::to_string(i));
        resp = client_c.call_sync("echo1", params);
        if (!resp.contains("result")) {
            std::cout << "[TEST] FAILED at " <<__LINE__<< ": Response error: " << serialize_json(resp["error"]) << std::endl;
            return 1;
        }
    }

    // client_b -> echo2 (1 вызов)
    resp = client_b.call_sync("echo2", Json::array());
    if (!resp.contains("result")) {
        std::cout << "[TEST] FAILED at " <<__LINE__<< ": Response error: " << serialize_json(resp["error"]) << std::endl;
        return 1;
    }

    // client_b -> echo_non_existing (3 вызова и еще 5 вызовов без статистики)
    for (int i = 0; i < 3 + 5; i++) {
        // Calls from 3 without statistic
        if (i == 3) {
            resp = client_b.call_sync("rpcbus.setServerStats", stats_disable_req);
            if (!resp.contains("result")) {
                std::cout << "[TEST] FAILED at " <<__LINE__<< ": Response error: " << serialize_json(resp["error"]) << std::endl;
                return 1;
            }
        }

        resp = client_b.call_sync("echo_non_existing", Json::array());
        if (!resp.contains("error")) {
            std::cout << "[TEST] FAILED at " <<__LINE__<< ": Response not error: " << serialize_json(resp["error"]) << std::endl;
            return 1;
        }
    }

    // === Запрос статистики: ===

    resp = client_a.call_sync("get_server_stats", Json::object());
    int system_result = system(("echo '" + resp.dump() + "'|jq .").c_str()); // Pretty json
    if (system_result != 0) {
        std::cout << "[TEST] FAILED: System command failed with return code: " << system_result << std::endl;
        return 1;
    }
    if (!resp.contains("result")) {
        std::cout << "[TEST] FAILED at " <<__LINE__<< ": Response error: " << serialize_json(resp["error"]) << std::endl;
        return 1;
    }

    Json global_stats = resp["result"];
    if (get_int64(global_stats, "current_connections") != 3 ||
        get_int64(global_stats, "total_connected")     != 2 ||
        get_int64(global_stats, "total_disconnected")  != 0) {
        std::cout << "[TEST] FAILED at " <<__LINE__<< ": Connection count error" << std::endl;
        return 1;
    }

    Json stats = resp["result"]["client_stats"];

    // --- Проверка вызовов: ---

    bool ok = true;
    ok &= check_stat_field(stats, "client_a", "rx_requests_count", 6);
    ok &= check_stat_field(stats, "client_a", "rx_requests_bytes", 387);
    ok &= check_stat_field(stats, "client_a", "rx_responses_count", 4);
    ok &= check_stat_field(stats, "client_a", "rx_responses_bytes", 158);
    ok &= check_stat_field(stats, "client_a", "rx_errors_count", 0);
    ok &= check_stat_field(stats, "client_a", "rx_errors_bytes", 0);
    ok &= check_stat_field(stats, "client_a", "rx_notifications_count", 1);
    ok &= check_stat_field(stats, "client_a", "rx_notifications_bytes", 142);
    ok &= check_stat_field(stats, "client_a", "tx_requests_count", 4);
    ok &= check_stat_field(stats, "client_a", "tx_requests_bytes", 345);
    ok &= check_stat_field(stats, "client_a", "tx_responses_count", 6);
    ok &= check_stat_field(stats, "client_a", "tx_responses_bytes", 2285);
    ok &= check_stat_field(stats, "client_a", "tx_errors_count", 0);
    ok &= check_stat_field(stats, "client_a", "tx_errors_bytes", 0);
    ok &= check_stat_field(stats, "client_a", "tx_notifications_count", 0);
    ok &= check_stat_field(stats, "client_a", "tx_notifications_bytes", 0);

    ok &= check_stat_field(stats, "client_b", "rx_requests_count", 0);
    ok &= check_stat_field(stats, "client_b", "rx_requests_bytes", 0);
    ok &= check_stat_field(stats, "client_b", "rx_responses_count", 5);
    ok &= check_stat_field(stats, "client_b", "rx_responses_bytes", 1428);
    ok &= check_stat_field(stats, "client_b", "rx_errors_count", 3);
    ok &= check_stat_field(stats, "client_b", "rx_errors_bytes", 348);
    ok &= check_stat_field(stats, "client_b", "rx_notifications_count", 0);
    ok &= check_stat_field(stats, "client_b", "rx_notifications_bytes", 0);
    ok &= check_stat_field(stats, "client_b", "tx_requests_count", 8);
    ok &= check_stat_field(stats, "client_b", "tx_requests_bytes", 523);
    ok &= check_stat_field(stats, "client_b", "tx_responses_count", 0);
    ok &= check_stat_field(stats, "client_b", "tx_responses_bytes", 0);
    ok &= check_stat_field(stats, "client_b", "tx_errors_count", 0);
    ok &= check_stat_field(stats, "client_b", "tx_errors_bytes", 0);
    ok &= check_stat_field(stats, "client_b", "tx_notifications_count", 1);
    ok &= check_stat_field(stats, "client_b", "tx_notifications_bytes", 139);

    ok &= check_stat_field(stats, "client_c", "rx_requests_count", 0);
    ok &= check_stat_field(stats, "client_c", "rx_requests_bytes", 0);
    ok &= check_stat_field(stats, "client_c", "rx_responses_count", 4);
    ok &= check_stat_field(stats, "client_c", "rx_responses_bytes", 980);
    ok &= check_stat_field(stats, "client_c", "rx_errors_count", 0);
    ok &= check_stat_field(stats, "client_c", "rx_errors_bytes", 0);
    ok &= check_stat_field(stats, "client_c", "rx_notifications_count", 1);
    ok &= check_stat_field(stats, "client_c", "rx_notifications_bytes", 142);
    ok &= check_stat_field(stats, "client_c", "tx_requests_count", 4);
    ok &= check_stat_field(stats, "client_c", "tx_requests_bytes", 303);
    ok &= check_stat_field(stats, "client_c", "tx_responses_count", 0);
    ok &= check_stat_field(stats, "client_c", "tx_responses_bytes", 0);
    ok &= check_stat_field(stats, "client_c", "tx_errors_count", 0);
    ok &= check_stat_field(stats, "client_c", "tx_errors_bytes", 0);
    ok &= check_stat_field(stats, "client_c", "tx_notifications_count", 0);
    ok &= check_stat_field(stats, "client_c", "tx_notifications_bytes", 0);

    if (!ok) {
        std::cout << "[TEST] FAILED at " <<__LINE__<< ": initial stats check\n";
        return 1;
    }
    std::cout << "[TEST] Initial stats check passed" << std::endl;

    // === Сброс статистики только для client_a ===
    Json reset_req = Json::object();
    reset_req.set("client_id", "client_a");
    client_b.call_sync("reset_server_stats", reset_req);

    Json stats_resp2 = client_b.call_sync("get_server_stats", Json::object());
    Json client_stats2 = stats_resp2["result"]["client_stats"];

    // client_a должен исчезнуть
    if (has_client_in_stat(client_stats2, "client_a")) {
        std::cout << "[TEST] FAILED at " <<__LINE__<< ": client_a not cleared\n";
        return 1;
    }
    // Но client_b и client_c должны остаться
    if (!has_client_in_stat(client_stats2, "client_b") ||
        !has_client_in_stat(client_stats2, "client_c")) {
        std::cout << "[TEST] FAILED at " <<__LINE__<< ": caller clients disappeared after reset\n";
        return 1;
    }
    std::cout << "[TEST] Reset client_a passed" << std::endl;

    // === Сброс ВСЕЙ статистики ===
    resp = client_b.call_sync("reset_server_stats", reset_all);
    if (!resp.contains("result")) {
        std::cout << "[TEST] FAILED at " <<__LINE__<< ": Response error: " << serialize_json(resp["error"]) << std::endl;
        return 1;
    }

    Json stats_resp3 = client_b.call_sync("get_server_stats", Json::object());
    if (!stats_resp3.contains("result")) {
        std::cout << "[TEST] FAILED at " <<__LINE__<< ": Response error: " << serialize_json(stats_resp3["error"]) << std::endl;
        return 1;
    }

    Json client_stats3 = stats_resp3["result"]["client_stats"];

    // Всё должно быть пусто
    if (!client_stats3.is_object()) {
        std::cout << "[TEST] FAILED at " <<__LINE__<< ": client_stats is not an object after reset all\n";
        return 1;
    }
    if (client_stats3.dump() != "{}")
    {
        std::cout << "[TEST] FAILED at " <<__LINE__<< ": client_stats wrong after after reset all. Got: " << client_stats3.dump() << "\n";
        return 1;
    }

    std::cout << "[TEST] Reset all passed" << std::endl;

    if (notification_counter.load() != 2) {
        std::cout << "[TEST] FAILED at " <<__LINE__<< ": notification_counter is " << notification_counter.load() << "\n";
        return 1;
    }

    std::cout << "[TEST] PASSED: statistic_test (multi-client, bytes, reset) completed!" << std::endl;
    return 0;
}
