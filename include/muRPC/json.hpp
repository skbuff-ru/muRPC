// include/muRPC/json.hpp
// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
#pragma once

#include <string>
#include <memory>
#include <stdexcept>
#include <muRPC/constants.hpp>

namespace muRPC {

inline constexpr std::string_view MESSAGE_DELIMITER = DEFAULT_MESSAGE_DELIMITER;


// Configurable RPC call prefix - defaults to "rpcbus." but can be overridden with -DMURPC_CALL_PREFIX
#ifndef MURPC_CALL_PREFIX
#define MURPC_CALL_PREFIX "rpcbus."
#endif

inline constexpr std::string_view RPC_CALL_PREFIX = MURPC_CALL_PREFIX;

// Helper function to construct system method names
inline std::string make_system_method_name(const std::string& method_name) {
    return std::string(RPC_CALL_PREFIX) + method_name;
}

class JsonValue;

using Json = JsonValue;

class JsonParseError : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

class JsonValue {
public:
    enum class Type {
        Null,
        Boolean,
        Number,
        String,
        Array,
        Object
    };

    // Конструкторы
    JsonValue();
    explicit JsonValue(std::nullptr_t);
    explicit JsonValue(bool b);
    explicit JsonValue(int i);
    explicit JsonValue(double d);
    explicit JsonValue(const std::string& s);
    explicit JsonValue(const char* s);
    explicit JsonValue(int64_t i);

    // Фабрики
    static JsonValue object();
    static JsonValue array();

    // Копирование и перемещение
    JsonValue(const JsonValue& other);
    JsonValue(JsonValue&& other) noexcept;
    JsonValue& operator=(const JsonValue& other);
    JsonValue& operator=(JsonValue&& other) noexcept;

    // Присваивание скаляров
    JsonValue& operator=(std::nullptr_t);
    JsonValue& operator=(bool b);
    JsonValue& operator=(int i);
    JsonValue& operator=(double d);
    JsonValue& operator=(const std::string& s);
    JsonValue& operator=(const char* s);
    JsonValue& operator=(int64_t i);

    // Установка полей в объект (новое!)
    void set(const std::string& key, const JsonValue& value);
    void set(const std::string& key, std::nullptr_t);
    void set(const std::string& key, bool b);
    void set(const std::string& key, int i);
    void set(const std::string& key, double d);
    void set(const std::string& key, const std::string& s);
    void set(const std::string& key, const char* s);
    void set(const std::string& key, int64_t i);

    // Проверки типа
    Type type() const;
    bool is_null() const;
    bool is_boolean() const;
    bool is_number() const;
    bool is_string() const;
    bool is_array() const;
    bool is_object() const;

    // Доступ к данным (только чтение)
    bool contains(const std::string& key) const;
    bool get_boolean() const;
    double get_number() const;
    std::string get_string() const;
    size_t array_size() const;

    // Операторы доступа (только для чтения — возвращают копию)
    JsonValue operator[](const std::string& key) const;
    JsonValue operator[](size_t index) const;

    // Сериализация
    std::string dump() const;

    // Установка элемента в массив по индексу
    void set(size_t index, const JsonValue& value);
    void set(size_t index, std::nullptr_t);
    void set(size_t index, bool b);
    void set(size_t index, int i);
    void set(size_t index, double d);
    void set(size_t index, const std::string& s);
    void set(size_t index, const char* s);
    void set(size_t index, int64_t i);

    ~JsonValue();

private:
    struct Impl;
    std::unique_ptr<Impl> pimpl_;

    friend JsonValue parse_json(const std::string& str);
    friend std::string serialize_json(const JsonValue& j);
};

// Утилиты
JsonValue parse_json(const std::string& str);
std::string serialize_json(const JsonValue& j);

} // namespace muRPC
