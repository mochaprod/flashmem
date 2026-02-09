#include <iostream>
#include <memory>
#include <functional>
#include <string_view>
#include <array>
#include <arpa/inet.h>
#include <boost/asio.hpp>
#include <xxhash.h>
#include <fmt/core.h>

#include "protocol.hpp"
#include "server.hpp"
#include "cell.hpp"

using boost::asio::ip::tcp;

constexpr uint32_t MAX_PART_SIZE = 16 * 1024 * 1024; // 16MB limit

flashmem::FMP::FMP(unsigned int shard_id, unsigned int connection_id, tcp::socket socket,
    std::function<void()> cleanup_callback)
    : bytes_read_(0), shard_id_(shard_id), connection_id_(connection_id), socket_(std::move(socket)),
    cleanup_callback_(cleanup_callback), timer_(socket_.get_executor()) {}

void flashmem::FMP::terminate_request() {
    spdlog::debug("Something went wrong terminate request");
    close();
}

void flashmem::FMP::read_uint32(uint32_t& length, std::function<void()> next) {
    auto self(shared_from_this());
    refresh_timeout(5);

    boost::asio::async_read(
        socket_,
        boost::asio::buffer(&length, sizeof(length)),
        [this, self, next, &length](boost::system::error_code ec, std::size_t copied) {
            if (!ec) {
                length = ntohl(length);
                bytes_read_ += copied;
                if (next) next();
            } else {
                terminate_request();
            }
        }
    );
}

void flashmem::FMP::read_headers() {
    auto self(shared_from_this());

    bytes_read_ = 0;
    read_uint32(magic_value_, [this, self]() {
        if (magic_value_ != MAGIC_VALUE) {
            terminate_request();
            return;
        }

        read_uint32(message_length_, [this, self]() {
            read_uint32(request_id_, [this, self]() {
                command_.reset();
                parts_.clear();
                read_parts();
            });
        });
    });
}

void flashmem::FMP::read_parts() {
    auto self(shared_from_this());

    read_part_length();
}

void flashmem::FMP::read_part_length() {
    auto self(shared_from_this());
    refresh_timeout(5);

    auto buf = std::make_shared<uint32_t>();

    boost::asio::async_read(
        socket_,
        boost::asio::buffer(buf.get(), sizeof(*buf)),
        [this, self, buf](boost::system::error_code ec, std::size_t copied) {
            if (!ec) {
                bytes_read_ += copied;
                read_part_body(ntohl(*buf));
            } else {
                terminate_request();
            }
        }
    );
}

void flashmem::FMP::read_part_body(uint32_t length) {
    auto self(shared_from_this());
    refresh_timeout(5);

    if (length > MAX_PART_SIZE) {
        terminate_request();
        return;
    }

    auto part = std::make_unique<std::string>();
    part->resize(length);

    // We need a reference to the string object that persists after the unique_ptr is moved into the lambda.
    // Since the string object is on the heap, its address is stable.
    auto& part_ref = *part;

    boost::asio::async_read(
        socket_,
        boost::asio::buffer(part_ref),
        [this, self, part = std::move(part)](boost::system::error_code ec, std::size_t copied) mutable {
            if (!ec) {
                bytes_read_ += copied;

                if (!command_) {
                    command_ = std::move(part);
                } else {
                    parts_.push_back(std::move(part));
                }

                if (bytes_read_ < message_length_) {
                    read_part_length();
                } else if (bytes_read_ == message_length_) {
                    auto command = std::make_unique<flashmem::Command>(
                        shard_id_,
                        connection_id_,
                        request_id_,
                        get_action_from_string(*command_),
                        std::move(parts_)
                    );
                    callback_(std::move(command));
                } else {
                    terminate_request();
                }
            } else {
                terminate_request();
            }
        }
    );
}

void flashmem::FMP::read(std::function<void(std::unique_ptr<flashmem::Command>)> callback) {
    callback_ = std::move(callback);
    bytes_read_ = 0;
    magic_value_ = 0;
    read_headers();
}

void flashmem::FMP::write(std::unique_ptr<flashmem::Result> result) {
    auto self(shared_from_this());

    // Ensure the data is owned by the Result object to prevent dangling string_views
    if (result->temp_buffer.empty()) {
        result->temp_buffer = std::string(result->view);
    }
    std::string_view content = result->temp_buffer;

    // Use a shared_ptr to keep the header data alive during the async write
    auto header = std::make_shared<std::array<uint32_t, 4>>();
    (*header)[0] = htonl(MAGIC_VALUE);
    (*header)[1] = htonl(static_cast<uint32_t>(content.size() + 16));
    (*header)[2] = htonl(static_cast<uint32_t>(result->request_id));
    (*header)[3] = htonl(static_cast<uint32_t>(result->status));

    std::array<boost::asio::const_buffer, 2> buffers = {
        boost::asio::buffer(*header),
        boost::asio::buffer(content)
    };

    boost::asio::async_write(
        socket_,
        buffers,
        // Capture header and result to ensure memory remains valid until write completes
        [this, self, header, result = std::move(result)](boost::system::error_code ec, std::size_t) {
            if (ec) {
                terminate_request();
            }
        }
    );
}

void flashmem::FMP::close() {
    boost::system::error_code ec;
    timer_.cancel();
    socket_.shutdown(tcp::socket::shutdown_both, ec);
    socket_.close(ec);
    callback_ = nullptr; // Break reference cycle with TCPSocketHandler

    cleanup_callback_();
}

void flashmem::FMP::refresh_timeout(long timeout_seconds = 5) {
    timer_.expires_after(std::chrono::seconds(timeout_seconds));
    timer_.async_wait([this, self = shared_from_this()](boost::system::error_code ec) {
        if (!ec) {
            close();
        }
    });
}

flashmem::Action flashmem::get_action_from_string(const std::string& str) {
    std::unordered_map<std::string, flashmem::Action> action_map = {
        { "SET", SET },
        { "GET", GET },
        { "TOPOLOGY", TOPOLOGY },
        { "NOOP", NOOP }
    };

    auto it = action_map.find(str);

    if (it != action_map.end()) {
        return it->second;
    } else {
        return NOOP;
    }
}
