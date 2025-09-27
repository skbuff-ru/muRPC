// impl/json_adapter_rapidjson.cpp
// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
#include <muRPC/json.hpp>
#include <rapidjson/document.h>
#include <rapidjson/stringbuffer.h>
#include <rapidjson/writer.h>
#include <memory>
#include <string>
#include <stdexcept>

namespace muRPC {

struct JsonValue::Impl {
    rapidjson::Document doc;

    Impl() {
        doc.SetNull();
    }

    // Глубокая копия из другого Impl
    Impl(const Impl& other) {
        doc.CopyFrom(other.doc, doc.GetAllocator());
    }
};

// --- Конструкторы ---
JsonValue::JsonValue() : pimpl_(std::make_unique<Impl>()) {}
JsonValue::JsonValue(std::nullptr_t) : pimpl_(std::make_unique<Impl>()) { pimpl_->doc.SetNull(); }
JsonValue::JsonValue(bool b) : pimpl_(std::make_unique<Impl>()) { pimpl_->doc.SetBool(b); }
JsonValue::JsonValue(int i) : pimpl_(std::make_unique<Impl>()) { pimpl_->doc.SetInt64(i); }
JsonValue::JsonValue(double d) : pimpl_(std::make_unique<Impl>()) { pimpl_->doc.SetDouble(d); }
JsonValue::JsonValue(const std::string& s) : pimpl_(std::make_unique<Impl>()) {
    pimpl_->doc.SetString(s.c_str(), (uint32_t)s.size(), pimpl_->doc.GetAllocator());
}
JsonValue::JsonValue(const char* s) : pimpl_(std::make_unique<Impl>()) {
    pimpl_->doc.SetString(s, pimpl_->doc.GetAllocator());
}
JsonValue::JsonValue(int64_t i) : pimpl_(std::make_unique<Impl>()) { pimpl_->doc.SetInt64(i); }

// --- Деструктор ---
JsonValue::~JsonValue() = default;

// --- Фабрики ---
JsonValue JsonValue::object() {
    JsonValue v;
    v.pimpl_->doc.SetObject();
    return v;
}

JsonValue JsonValue::array() {
    JsonValue v;
    v.pimpl_->doc.SetArray();
    return v;
}

// --- Копирование ---
JsonValue::JsonValue(const JsonValue& other)
    : pimpl_(std::make_unique<Impl>(*other.pimpl_)) {}

JsonValue::JsonValue(JsonValue&& other) noexcept = default;

JsonValue& JsonValue::operator=(const JsonValue& other) {
    if (this != &other) {
        pimpl_ = std::make_unique<Impl>(*other.pimpl_);
    }
    return *this;
}

JsonValue& JsonValue::operator=(JsonValue&& other) noexcept = default;

// --- Присваивание скаляров ---
JsonValue& JsonValue::operator=(std::nullptr_t) { pimpl_->doc.SetNull(); return *this; }
JsonValue& JsonValue::operator=(bool b) { pimpl_->doc.SetBool(b); return *this; }
JsonValue& JsonValue::operator=(int i) { pimpl_->doc.SetInt64(i); return *this; }
JsonValue& JsonValue::operator=(double d) { pimpl_->doc.SetDouble(d); return *this; }
JsonValue& JsonValue::operator=(const std::string& s) {
    pimpl_->doc.SetString(s.c_str(), (uint32_t)s.size(), pimpl_->doc.GetAllocator());
    return *this;
}
JsonValue& JsonValue::operator=(const char* s) {
    pimpl_->doc.SetString(s, pimpl_->doc.GetAllocator());
    return *this;
}
JsonValue& JsonValue::operator=(int64_t i) {
    pimpl_->doc.SetInt64(i);
    return *this;
}

// --- Методы set ---
void JsonValue::set(const std::string& key, const JsonValue& value) {
    if (!pimpl_->doc.IsObject()) {
        pimpl_->doc.SetObject();
    }
    rapidjson::Value k(key.c_str(), (uint32_t)key.size(), pimpl_->doc.GetAllocator());
    rapidjson::Value v;
    v.CopyFrom(value.pimpl_->doc, pimpl_->doc.GetAllocator());
    pimpl_->doc.AddMember(k, v, pimpl_->doc.GetAllocator());
}

void JsonValue::set(const std::string& key, std::nullptr_t) {
    if (!pimpl_->doc.IsObject()) pimpl_->doc.SetObject();
    rapidjson::Value k(key.c_str(), (uint32_t)key.size(), pimpl_->doc.GetAllocator());
    rapidjson::Value v;
    v.SetNull();
    pimpl_->doc.AddMember(k, v, pimpl_->doc.GetAllocator());
}

void JsonValue::set(const std::string& key, bool b) {
    if (!pimpl_->doc.IsObject()) pimpl_->doc.SetObject();
    rapidjson::Value k(key.c_str(), (uint32_t)key.size(), pimpl_->doc.GetAllocator());
    pimpl_->doc.AddMember(k, b, pimpl_->doc.GetAllocator());
}

void JsonValue::set(const std::string& key, int i) {
    if (!pimpl_->doc.IsObject()) pimpl_->doc.SetObject();
    rapidjson::Value k(key.c_str(), (uint32_t)key.size(), pimpl_->doc.GetAllocator());
    pimpl_->doc.AddMember(k, i, pimpl_->doc.GetAllocator());
}

void JsonValue::set(const std::string& key, double d) {
    if (!pimpl_->doc.IsObject()) pimpl_->doc.SetObject();
    rapidjson::Value k(key.c_str(), (uint32_t)key.size(), pimpl_->doc.GetAllocator());
    pimpl_->doc.AddMember(k, d, pimpl_->doc.GetAllocator());
}

void JsonValue::set(const std::string& key, const std::string& s) {
    if (!pimpl_->doc.IsObject()) pimpl_->doc.SetObject();
    rapidjson::Value k(key.c_str(), (uint32_t)key.size(), pimpl_->doc.GetAllocator());
    rapidjson::Value v(s.c_str(), (uint32_t)s.size(), pimpl_->doc.GetAllocator());
    pimpl_->doc.AddMember(k, v, pimpl_->doc.GetAllocator());
}

void JsonValue::set(const std::string& key, const char* s) {
    if (!pimpl_->doc.IsObject()) pimpl_->doc.SetObject();
    rapidjson::Value k(key.c_str(), (uint32_t)key.size(), pimpl_->doc.GetAllocator());
    rapidjson::Value v(s, pimpl_->doc.GetAllocator());
    pimpl_->doc.AddMember(k, v, pimpl_->doc.GetAllocator());
}

void JsonValue::set(const std::string& key, int64_t i) {
    if (!pimpl_->doc.IsObject()) {
        pimpl_->doc.SetObject();
    }
    rapidjson::Value k(key.c_str(), (uint32_t)key.size(), pimpl_->doc.GetAllocator());
    pimpl_->doc.AddMember(k, i, pimpl_->doc.GetAllocator());
}

// --- Тип и проверки ---
auto JsonValue::type() const -> Type {
    switch (pimpl_->doc.GetType()) {
        case rapidjson::kNullType:    return Type::Null;
        case rapidjson::kFalseType:
        case rapidjson::kTrueType:    return Type::Boolean;
        case rapidjson::kNumberType:  return Type::Number;
        case rapidjson::kStringType:  return Type::String;
        case rapidjson::kArrayType:   return Type::Array;
        case rapidjson::kObjectType:  return Type::Object;
        default:                      return Type::Null;
    }
}

bool JsonValue::is_null() const { return pimpl_->doc.IsNull(); }
bool JsonValue::is_boolean() const { return pimpl_->doc.IsBool(); }
bool JsonValue::is_number() const { return pimpl_->doc.IsNumber(); }
bool JsonValue::is_string() const { return pimpl_->doc.IsString(); }
bool JsonValue::is_array() const { return pimpl_->doc.IsArray(); }
bool JsonValue::is_object() const { return pimpl_->doc.IsObject(); }

// --- Доступ к данным ---
bool JsonValue::contains(const std::string& key) const {
    if (!pimpl_->doc.IsObject()) return false;
    return pimpl_->doc.HasMember(key.c_str());
}

bool JsonValue::get_boolean() const { 
    if (!pimpl_->doc.IsBool()) { 
        throw std::runtime_error("Value is not a boolean"); 
    } 
    return pimpl_->doc.GetBool(); }
double JsonValue::get_number() const { 
    if (!pimpl_->doc.IsNumber()) { 
        throw std::runtime_error("Value is not a number"); 
    } 
    return pimpl_->doc.GetDouble(); }
std::string JsonValue::get_string() const {
    if (!pimpl_->doc.IsString()) {
        throw std::runtime_error("Value is not a string");
    }
    return std::string(pimpl_->doc.GetString(), pimpl_->doc.GetStringLength());
}
size_t JsonValue::array_size() const { return pimpl_->doc.Size(); }

// --- Операторы доступа (чтение) ---
JsonValue JsonValue::operator[](const std::string& key) const {
    if (pimpl_->doc.IsObject() && pimpl_->doc.HasMember(key.c_str())) {
        const auto& val = pimpl_->doc[key.c_str()];
        JsonValue v;
        v.pimpl_->doc.CopyFrom(val, v.pimpl_->doc.GetAllocator());
        return v;
    }
    return JsonValue(nullptr);
}

JsonValue JsonValue::operator[](size_t index) const {
    if (pimpl_->doc.IsArray() && index < pimpl_->doc.Size()) {
        const auto& val = pimpl_->doc[static_cast<rapidjson::SizeType>(index)];
        JsonValue v;
        v.pimpl_->doc.CopyFrom(val, v.pimpl_->doc.GetAllocator());
        return v;
    }
    return JsonValue(nullptr);
}

// --- Сериализация ---
std::string JsonValue::dump() const {
    rapidjson::StringBuffer buffer;
    rapidjson::Writer<rapidjson::StringBuffer> writer(buffer);
    pimpl_->doc.Accept(writer);
    return buffer.GetString();
}

// --- Утилиты ---
JsonValue parse_json(const std::string& str) {
    rapidjson::Document doc;
    doc.Parse(str.c_str(), str.size());

    if (doc.HasParseError()) {
        throw JsonParseError("Invalid JSON");
    }

    JsonValue v;
    v.pimpl_->doc.CopyFrom(doc, v.pimpl_->doc.GetAllocator());
    return v;
}

std::string serialize_json(const JsonValue& j) {
    rapidjson::StringBuffer buffer;
    rapidjson::Writer<rapidjson::StringBuffer> writer(buffer);
    j.pimpl_->doc.Accept(writer);
    return buffer.GetString();
}

void JsonValue::set(size_t index, const JsonValue& value) {
    if (!pimpl_->doc.IsArray()) {
        pimpl_->doc.SetArray();
    }
    auto& alloc = pimpl_->doc.GetAllocator();
    if (index >= pimpl_->doc.Size()) {
        pimpl_->doc.Reserve(static_cast<rapidjson::SizeType>(index + 1), alloc);
        while (pimpl_->doc.Size() <= index) {
            pimpl_->doc.PushBack(rapidjson::Value(), alloc);
        }
    }
    pimpl_->doc[static_cast<rapidjson::SizeType>(index)].CopyFrom(value.pimpl_->doc, alloc);
}

void JsonValue::set(size_t index, std::nullptr_t) {
    if (!pimpl_->doc.IsArray()) pimpl_->doc.SetArray();
    auto& alloc = pimpl_->doc.GetAllocator();
    if (index >= pimpl_->doc.Size()) {
        pimpl_->doc.Reserve(static_cast<rapidjson::SizeType>(index + 1), alloc);
        while (pimpl_->doc.Size() <= index) {
            pimpl_->doc.PushBack(rapidjson::Value(), alloc);
        }
    }
    pimpl_->doc[static_cast<rapidjson::SizeType>(index)] = rapidjson::Value();
}

void JsonValue::set(size_t index, bool b) {
    if (!pimpl_->doc.IsArray()) pimpl_->doc.SetArray();
    auto& alloc = pimpl_->doc.GetAllocator();
    if (index >= pimpl_->doc.Size()) {
        pimpl_->doc.Reserve(static_cast<rapidjson::SizeType>(index + 1), alloc);
        while (pimpl_->doc.Size() <= index) {
            pimpl_->doc.PushBack(rapidjson::Value(), alloc);
        }
    }
    pimpl_->doc[static_cast<rapidjson::SizeType>(index)] = rapidjson::Value(b);
}

void JsonValue::set(size_t index, int i) {
    if (!pimpl_->doc.IsArray()) pimpl_->doc.SetArray();
    auto& alloc = pimpl_->doc.GetAllocator();
    if (index >= pimpl_->doc.Size()) {
        pimpl_->doc.Reserve(static_cast<rapidjson::SizeType>(index + 1), alloc);
        while (pimpl_->doc.Size() <= index) {
            pimpl_->doc.PushBack(rapidjson::Value(), alloc);
        }
    }
    pimpl_->doc[static_cast<rapidjson::SizeType>(index)] = rapidjson::Value(i);
}

void JsonValue::set(size_t index, double d) {
    if (!pimpl_->doc.IsArray()) pimpl_->doc.SetArray();
    auto& alloc = pimpl_->doc.GetAllocator();
    if (index >= pimpl_->doc.Size()) {
        pimpl_->doc.Reserve(static_cast<rapidjson::SizeType>(index + 1), alloc);
        while (pimpl_->doc.Size() <= index) {
            pimpl_->doc.PushBack(rapidjson::Value(), alloc);
        }
    }
    pimpl_->doc[static_cast<rapidjson::SizeType>(index)] = rapidjson::Value(d);
}

void JsonValue::set(size_t index, const std::string& s) {
    if (!pimpl_->doc.IsArray()) pimpl_->doc.SetArray();
    auto& alloc = pimpl_->doc.GetAllocator();
    if (index >= pimpl_->doc.Size()) {
        pimpl_->doc.Reserve(static_cast<rapidjson::SizeType>(index + 1), alloc);
        while (pimpl_->doc.Size() <= index) {
            pimpl_->doc.PushBack(rapidjson::Value(), alloc);
        }
    }
    pimpl_->doc[static_cast<rapidjson::SizeType>(index)] = rapidjson::Value(s.c_str(), (uint32_t)s.size(), alloc);
}

void JsonValue::set(size_t index, const char* s) {
    if (!pimpl_->doc.IsArray()) pimpl_->doc.SetArray();
    auto& alloc = pimpl_->doc.GetAllocator();
    if (index >= pimpl_->doc.Size()) {
        pimpl_->doc.Reserve(static_cast<rapidjson::SizeType>(index + 1), alloc);
        while (pimpl_->doc.Size() <= index) {
            pimpl_->doc.PushBack(rapidjson::Value(), alloc);
        }
    }
    pimpl_->doc[static_cast<rapidjson::SizeType>(index)] = rapidjson::Value(s, alloc);
}

void JsonValue::set(size_t index, int64_t i) {
    if (!pimpl_->doc.IsArray()) {
        pimpl_->doc.SetArray();
    }
    auto& alloc = pimpl_->doc.GetAllocator();
    if (index >= pimpl_->doc.Size()) {
        pimpl_->doc.Reserve(static_cast<rapidjson::SizeType>(index + 1), alloc);
        while (pimpl_->doc.Size() <= index) {
            pimpl_->doc.PushBack(rapidjson::Value(), alloc);
        }
    }
    pimpl_->doc[static_cast<rapidjson::SizeType>(index)] = rapidjson::Value(i);
}

} // namespace muRPC
