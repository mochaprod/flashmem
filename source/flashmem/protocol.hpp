#pragma once

#include <iostream>
#include <memory>
#include <functional>
#include <unordered_map>
#include <optional>
#include <string_view>
#include <boost/asio.hpp>

#include "cell.hpp"

using boost::asio::ip::tcp;

namespace flashmem {

constexpr uint32_t MAGIC_VALUE = 0xCAFEBEEF;

enum Action {
    SET, GET, TOPOLOGY, NOOP
};

Action get_action_from_string(const std::string& str);

struct Command {
    unsigned int source_id;
    unsigned int connection_id;
    unsigned int request_id;
    Action action;
    std::vector<std::unique_ptr<std::string>> arguments;

    bool is_keyable() {
        return action == SET || action == GET;
    }
};


struct Result {
    unsigned int source_id;
    unsigned int connection_id;
    unsigned int request_id;
    unsigned int status;
    std::string temp_buffer;
    std::string_view view;
};

// flashmem protocol FMP. Supports multiplexing.
/**
 * Reads from a TCP socket. Protocol is:
 * [4 bytes - magic number] [4 bytes - total message length M] [4 bytes - request_id] [4 bytes - part i length L_i] [L_i bytes - part i body]
 * Sum of 4 bytes + 4 bytes + 4 * P + L_1...L_P = M
 *
 * The first part is always a command.
 *
 * Response:
 * [4 bytes - total message length M] [M bytes message body]
 */
class FMP : public std::enable_shared_from_this<FMP> {
private:
    uint32_t magic_value_;
    uint32_t message_length_;
    uint32_t request_id_;

    uint32_t bytes_read_;
    std::unique_ptr<std::string> command_;
    std::vector<std::unique_ptr<std::string>> parts_;

    unsigned int shard_id_;
    unsigned int connection_id_;
    tcp::socket socket_;
    boost::asio::steady_timer timer_;

    std::function<void(std::unique_ptr<flashmem::Command>)> callback_;
    std::function<void()> cleanup_callback_;

    void terminate_request();

    void read_uint32(uint32_t& length, std::function<void()> next);
    void read_headers();
    void read_parts();

    void read_part_length();
    void read_part_body(uint32_t length);
    void refresh_timeout(long timeout_seconds);

public:
    FMP(unsigned int shard_id, unsigned int connection_id, tcp::socket socket, std::function<void()> cleanup_callback);

    void read(std::function<void(std::unique_ptr<flashmem::Command>)> callback);
    void write(std::unique_ptr<Result> result);
    void close();
};


}
