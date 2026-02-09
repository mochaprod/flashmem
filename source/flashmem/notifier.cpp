#include <iostream>
#include <memory>
#include <boost/asio.hpp>
#include <fcntl.h>
#include <unistd.h>
#include <stdexcept>

#include "notifier.hpp"

flashmem::Notifier::Notifier(boost::asio::io_context& io_context) : stream_descriptor_(io_context) {
    int fds[2];

    if (pipe(fds) == -1) {
        throw std::runtime_error("Failed to create pipe");
    }

    fcntl(fds[0], F_SETFL, O_NONBLOCK);
    fcntl(fds[1], F_SETFL, O_NONBLOCK);

    read_fd_ = fds[0];
    write_fd_ = fds[1];

    stream_descriptor_.assign(read_fd_);
}

flashmem::Notifier::~Notifier() {
    if (write_fd_ != -1) {
        close(write_fd_);
    }
}

void flashmem::Notifier::notify() {
    char b = 1;

    ::write(write_fd_, &b, 1);
}
