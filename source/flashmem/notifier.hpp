#pragma once

#include <boost/asio.hpp>
#include <fcntl.h>
#include <unistd.h>

namespace flashmem {

class Notifier {
private:
    boost::asio::posix::stream_descriptor stream_descriptor_;
    int read_fd_;
    int write_fd_;
    char read_buffer_[8];

public:
    Notifier(boost::asio::io_context& io_context);

    ~Notifier();

    void notify();

    template <typename H>
    void async_wait(H&& handler) {
        stream_descriptor_.async_read_some(
            boost::asio::buffer(read_buffer_),
            std::forward<H>(handler)
        );
    }
};

}
