// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
// tests/mu_busctl_test.cpp
#include <muRPC/server.hpp>
#include <muRPC/client.hpp>
#include <thread>
#include <iostream>
#include <chrono>
#include <cstdlib>
#include <string>
#include <cassert>
#include <atomic>
#include <fstream>
#ifdef __linux__
#include <sys/wait.h>
#endif

using namespace muRPC;

int main() {
    const uint16_t TEST_PORT = 8092;
    const std::string TEST_CLIENT_ID = "testctl_client";
    const std::string TEST_METHOD = "test.ping";
    Json resp;

    // === Запуск сервера ===
    // Create config JSON as string
    std::string config = "{\"port\":" + std::to_string(TEST_PORT) + ",\"host\":\"127.0.0.1\"}";
    Server server(config);
    server.register_method("server.add", [](const Json& req) {
        auto a = req["params"][0].get_number();
        auto b = req["params"][1].get_number();
        Json response = Json::object();
        response.set("jsonrpc", "2.0");
        response.set("result", a + b);
        response.set("id", req["id"]);
        return response;
    });

    // === Клиент A: регистрирует себя, метод и подписывается ===
    muRPC::Json config_a = muRPC::Json::object();
    config_a.set("host", "127.0.0.1");
    config_a.set("port", static_cast<int>(TEST_PORT));
    auto client_a = std::make_shared<Client>(config_a);

    resp = client_a->register_client(TEST_CLIENT_ID);
    if (!resp.contains("result")) {
        std::cout << "[TEST] FAILED at " <<__LINE__<< ": Failed to register client: " << serialize_json(resp["error"]) << std::endl;
        return 1;
    }

    resp = client_a->register_method(TEST_METHOD, [](const Json&) {
        return Json("pong");
    });
    if (!resp.contains("result")) {
        std::cout << "[TEST] FAILED at " <<__LINE__<< ": Failed to register method: " << serialize_json(resp["error"]) << std::endl;
        return 1;
    }

    resp = client_a->subscribe_notification("system.tick", [&](const Json& /*params*/) {} );
    if (!resp.contains("result")) {
        std::cout << "[TEST] FAILED at " <<__LINE__<< ": Failed to subscribe event: " << serialize_json(resp["error"]) << std::endl;
        return 1;
    }

    // === Вспомогательная функция ===
    auto run_busctl = [&](const std::vector<std::string>& args) -> std::pair<int, std::string> {
        std::string cmd = "../tools/mu_busctl --port " + std::to_string(TEST_PORT);
        for (const auto& arg : args) {
            cmd += " \"" + arg + "\"";
        }
        cmd += " 2>&1";

        // Check if we're running from build directory
        std::ifstream test_file("./tools/mu_busctl");
        if (test_file.good()) {
            cmd = "./tools/mu_busctl --port " + std::to_string(TEST_PORT);
            for (const auto& arg : args) {
                cmd += " \"" + arg + "\"";
            }
            cmd += " 2>&1";
        } else {
            cmd = "../tools/mu_busctl --port " + std::to_string(TEST_PORT);
            for (const auto& arg : args) {
                cmd += " \"" + arg + "\"";
            }
            cmd += " 2>&1";
        }

        FILE* pipe = popen(cmd.c_str(), "r");
        if (!pipe) {
            return { -1, "popen failed" };
        }
        std::string output;
        char buffer[512];
        while (fgets(buffer, sizeof(buffer), pipe) != nullptr) {
            output += buffer;
        }
        int exit_code = pclose(pipe);
#ifdef _WIN32
        return { exit_code, output };
#else
        return { WEXITSTATUS(exit_code), output };
#endif
    };

    bool all_passed = true;

    // --- Тест 1: list-clients ---
    {
        auto [code, out] = run_busctl({"list-clients"});
        if (code != 0 || out.find(TEST_CLIENT_ID) == std::string::npos) {
            std::cerr << "[FAIL] list-clients: code=" << code << ", output=" << out << std::endl;
            all_passed = false;
        } else {
            std::cout << "[OK] list-clients" << std::endl;
        }
    }

    // --- Тест 2: list-methods <client_id> ---
    if (all_passed) {
        auto [code, out] = run_busctl({"list-methods", TEST_CLIENT_ID});
        if (code != 0 || out.find(TEST_METHOD) == std::string::npos) {
            std::cerr << "[FAIL] list-methods: code=" << code << ", output=" << out << std::endl;
            all_passed = false;
        } else {
            std::cout << "[OK] list-methods" << std::endl;
        }
    }

    // --- Тест 3: call серверного метода ---
    if (all_passed) {
        auto [code, out] = run_busctl({"call", "server.add", "[3,4]"});
        if (code != 0 || out.find("7") == std::string::npos) {
            std::cerr << "[FAIL] call server.add: code=" << code << ", output=" << out << std::endl;
            all_passed = false;
        } else {
            std::cout << "[OK] call server.add" << std::endl;
        }
    }

    // --- Тест 4: call клиентского метода ---
    if (all_passed) {
        auto [code, out] = run_busctl({"call", TEST_METHOD, "[]"});
        if (code != 0 || out.find("\"pong\"") == std::string::npos) {
            std::cerr << "[FAIL] call client method: code=" << code << ", output=" << out << std::endl;
            all_passed = false;
        } else {
            std::cout << "[OK] call client method" << std::endl;
        }
    }

    // --- Тест 5: list-subscriptions (пусто) ---
    if (all_passed) {
        auto [code, out] = run_busctl({"list-subscriptions", TEST_CLIENT_ID});
        if (code != 0 || out.find("\"system.tick\"") == std::string::npos) {
            std::cerr << "[FAIL] list-subscriptions: code=" << code << ", output=" << out << std::endl;
            all_passed = false;
        } else {
            std::cout << "[OK] list-subscriptions" << std::endl;
        }
    }

    if (all_passed) {
        std::cout << "\n[TEST] PASSED: All mu_busctl tests passed!" << std::endl;
        return 0;
    } else {
        std::cerr << "\n[TEST] FAILED: Some mu_busctl tests failed." << std::endl;
        return 1;
    }
}
