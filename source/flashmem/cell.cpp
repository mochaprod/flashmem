#include <list>
#include <unordered_map>
#include <functional>
#include <optional>
#include <fmt/core.h>

#include "cell.hpp"

namespace flashmem {

flashmem::Cell::Cell(int capacity) : capacity_(capacity) {
    index_.reserve(capacity);
}

void flashmem::Cell::set(std::string key, flashmem::Value value) {
    auto it = index_.find(key);

    if (it != index_.end()) {
        it->second->second = std::move(value);
        // Move to front (LRU)
        items_.splice(items_.begin(), items_, it->second);
        return;
    }

    if (!items_.empty() && items_.size() >= static_cast<std::size_t>(capacity_)) {
        // Evict LRU
        auto& back = items_.back();
        index_.erase(back.first);
        items_.pop_back();
    }

    items_.emplace_front(std::move(key), std::move(value));
    // Store string_view pointing to the key inside the list
    index_.emplace(items_.front().first, items_.begin());
}

std::optional<std::string_view> flashmem::Cell::get(const std::string& key) {
    auto it = index_.find(key);

    if (it != index_.end()) {
        // Move to front (LRU)
        items_.splice(items_.begin(), items_, it->second);
        return it->second->second;
    } else {
        return std::nullopt;
    }
}

}
