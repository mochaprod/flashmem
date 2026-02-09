#pragma once

#include <list>
#include <unordered_map>
#include <string>
#include <variant>
#include <functional>
#include <optional>
#include <string_view>
#include <utility>

namespace flashmem {

using Value = std::string;

/**
 * A Cell class is a simple key-value store with LRU eviction policy
 */
class Cell {
private:
    int capacity_;
    std::list<std::pair<std::string, Value>> items_;
    std::unordered_map<std::string_view, std::list<std::pair<std::string, Value>>::iterator> index_;

public:
    Cell(int capacity);

    void set(std::string key, Value value);

    std::optional<std::string_view> get(const std::string& key);
};

}
