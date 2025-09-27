// impl/json_adapter_nlohmann.cpp
// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
#include <muRPC/json.hpp>
#include <nlohmann/json.hpp>
#include <memory>

using json = nlohmann::json;

namespace muRPC {

struct JsonValue::Impl {
    json value;
    Impl() : value(nullptr) {}
    explicit Impl(json&& j) : value(std::move(j)) {}
    explicit Impl(const json& j) : value(j) {}
};

// --- Конструкторы ---
JsonValue::JsonValue() : pimpl_(std::make_unique<Impl>()) {}
JsonValue::JsonValue(std::nullptr_t) : pimpl_(std::make_unique<Impl>(json(nullptr))) {}
JsonValue::JsonValue(bool b) : pimpl_(std::make_unique<Impl>(json(b))) {}
JsonValue::JsonValue(int i) : pimpl_(std::make_unique<Impl>(json(i))) {}
JsonValue::JsonValue(double d) : pimpl_(std::make_unique<Impl>(json(d))) {}
JsonValue::JsonValue(const std::string& s) : pimpl_(std::make_unique<Impl>(json(s))) {}
JsonValue::JsonValue(const char* s) : pimpl_(std::make_unique<Impl>(json(s))) {}
JsonValue::JsonValue(int64_t i) : pimpl_(std::make_unique<Impl>(json(i))) {}

// --- Деструктор ---
JsonValue::~JsonValue() = default;

// --- Фабрики ---
JsonValue JsonValue::object() {
    JsonValue v;
    v.pimpl_ = std::make_unique<Impl>(json::object());
    return v;
}
JsonValue JsonValue::array() {
    JsonValue v;
    v.pimpl_ = std::make_unique<Impl>(json::array());
    return v;
}

// --- Копирование ---
JsonValue::JsonValue(const JsonValue& other)
    : pimpl_(std::make_unique<Impl>(other.pimpl_->value)) {}
JsonValue::JsonValue(JsonValue&& other) noexcept = default;
JsonValue& JsonValue::operator=(const JsonValue& other) {
    if (this != &other) {
        pimpl_ = std::make_unique<Impl>(other.pimpl_->value);
    }
    return *this;
}
JsonValue& JsonValue::operator=(JsonValue&& other) noexcept = default;

// --- Присваивание скаляров ---
JsonValue& JsonValue::operator=(std::nullptr_t) { pimpl_->value = nullptr; return *this; }
JsonValue& JsonValue::operator=(bool b) { pimpl_->value = b; return *this; }
JsonValue& JsonValue::operator=(int i) { pimpl_->value = i; return *this; }
JsonValue& JsonValue::operator=(double d) { pimpl_->value = d; return *this; }
JsonValue& JsonValue::operator=(const std::string& s) { pimpl_->value = s; return *this; }
JsonValue& JsonValue::operator=(const char* s) { pimpl_->value = s; return *this; }
JsonValue& JsonValue::operator=(int64_t i) { pimpl_->value = i; return *this; }

// --- Методы set (объекты) ---
void JsonValue::set(const std::string& key, const JsonValue& value) {
    if (!pimpl_->value.is_object()) {
        pimpl_->value = json::object();
    }
    pimpl_->value[key] = value.pimpl_->value;
}
void JsonValue::set(const std::string& key, std::nullptr_t) {
    if (!pimpl_->value.is_object()) {
        pimpl_->value = json::object();
    }
    pimpl_->value[key] = nullptr;
}
void JsonValue::set(const std::string& key, bool b) {
    if (!pimpl_->value.is_object()) {
        pimpl_->value = json::object();
    }
    pimpl_->value[key] = b;
}
void JsonValue::set(const std::string& key, int i) {
    if (!pimpl_->value.is_object()) {
        pimpl_->value = json::object();
    }
    pimpl_->value[key] = i;
}
void JsonValue::set(const std::string& key, double d) {
    if (!pimpl_->value.is_object()) {
        pimpl_->value = json::object();
    }
    pimpl_->value[key] = d;
}
void JsonValue::set(const std::string& key, const std::string& s) {
    if (!pimpl_->value.is_object()) {
        pimpl_->value = json::object();
    }
    pimpl_->value[key] = s;
}
void JsonValue::set(const std::string& key, const char* s) {
    if (!pimpl_->value.is_object()) {
        pimpl_->value = json::object();
    }
    pimpl_->value[key] = s;
}
void JsonValue::set(const std::string& key, int64_t i) {
    if (!pimpl_->value.is_object()) {
        pimpl_->value = json::object();
    }
    pimpl_->value[key] = i;
}

// --- Тип и проверки ---
auto JsonValue::type() const -> Type {
    switch (pimpl_->value.type()) {
        case json::value_t::null: return Type::Null;
        case json::value_t::boolean: return Type::Boolean;
        case json::value_t::number_integer:
        case json::value_t::number_unsigned:
        case json::value_t::number_float: return Type::Number;
        case json::value_t::string: return Type::String;
        case json::value_t::array: return Type::Array;
        case json::value_t::object: return Type::Object;
        default: return Type::Null;
    }
}
bool JsonValue::is_null() const { return pimpl_->value.is_null(); }
bool JsonValue::is_boolean() const { return pimpl_->value.is_boolean(); }
bool JsonValue::is_number() const { return pimpl_->value.is_number(); }
bool JsonValue::is_string() const { return pimpl_->value.is_string(); }
bool JsonValue::is_array() const { return pimpl_->value.is_array(); }
bool JsonValue::is_object() const { return pimpl_->value.is_object(); }

// --- Доступ к данным ---
bool JsonValue::contains(const std::string& key) const {
    return pimpl_->value.is_object() && pimpl_->value.contains(key);
}
bool JsonValue::get_boolean() const {
    if (!pimpl_->value.is_boolean()) {
        throw std::runtime_error("Value is not a boolean");
    }
    return pimpl_->value.get<bool>();
}
double JsonValue::get_number() const {
    if (!pimpl_->value.is_number()) {
        throw std::runtime_error("Value is not a number");
    }
    return pimpl_->value.get<double>();
}
std::string JsonValue::get_string() const {
    if (!pimpl_->value.is_string()) {
        throw std::runtime_error("Value is not a string");
    }
    return pimpl_->value.get<std::string>();
}
size_t JsonValue::array_size() const { return pimpl_->value.size(); }

// --- Операторы доступа (только чтение) ---
JsonValue JsonValue::operator[](const std::string& key) const {
    if (pimpl_->value.is_object() && pimpl_->value.contains(key)) {
        JsonValue v;
        v.pimpl_ = std::make_unique<Impl>(pimpl_->value[key]);
        return v;
    }
    return JsonValue(nullptr);
}
JsonValue JsonValue::operator[](size_t index) const {
    if (pimpl_->value.is_array() && index < pimpl_->value.size()) {
        JsonValue v;
        v.pimpl_ = std::make_unique<Impl>(pimpl_->value[index]);
        return v;
    }
    return JsonValue(nullptr);
}

// --- Сериализация ---
std::string JsonValue::dump() const {
    try {
        return pimpl_->value.dump();
    } catch (const std::exception& e) {
        throw std::runtime_error(std::string("JSON serialization error: ") + e.what());
    }
}

// --- Утилиты ---
JsonValue parse_json(const std::string& str) {
    try {
        json j = json::parse(str);
        JsonValue v;
        v.pimpl_ = std::make_unique<JsonValue::Impl>(std::move(j));
        return v;
    } catch (const json::parse_error&) {
        throw JsonParseError("Invalid JSON");
    }
}
std::string serialize_json(const JsonValue& j) {
    try {
        return j.pimpl_->value.dump();
    } catch (const std::exception& e) {
        throw std::runtime_error(std::string("JSON serialization error: ") + e.what());
    }
}

// --- Установка элемента в массив по индексу (новое!) ---
void JsonValue::set(size_t index, const JsonValue& value) {
    if (!pimpl_->value.is_array()) {
        pimpl_->value = json::array();
    }
    pimpl_->value[static_cast<json::size_type>(index)] = value.pimpl_->value;
}

void JsonValue::set(size_t index, std::nullptr_t) {
    if (!pimpl_->value.is_array()) {
        pimpl_->value = json::array();
    }
    pimpl_->value[static_cast<json::size_type>(index)] = nullptr;
}

void JsonValue::set(size_t index, bool b) {
    if (!pimpl_->value.is_array()) {
        pimpl_->value = json::array();
    }
    pimpl_->value[static_cast<json::size_type>(index)] = b;
}

void JsonValue::set(size_t index, int i) {
    if (!pimpl_->value.is_array()) {
        pimpl_->value = json::array();
    }
    pimpl_->value[static_cast<json::size_type>(index)] = i;
}

void JsonValue::set(size_t index, double d) {
    if (!pimpl_->value.is_array()) {
        pimpl_->value = json::array();
    }
    pimpl_->value[static_cast<json::size_type>(index)] = d;
}

void JsonValue::set(size_t index, const std::string& s) {
    if (!pimpl_->value.is_array()) {
        pimpl_->value = json::array();
    }
    pimpl_->value[static_cast<json::size_type>(index)] = s;
}

void JsonValue::set(size_t index, const char* s) {
    if (!pimpl_->value.is_array()) {
        pimpl_->value = json::array();
    }
    pimpl_->value[static_cast<json::size_type>(index)] = s;
}

void JsonValue::set(size_t index, int64_t i) {
    if (!pimpl_->value.is_array()) {
        pimpl_->value = json::array();
    }
    pimpl_->value[static_cast<json::size_type>(index)] = i;
}

} // namespace muRPC
