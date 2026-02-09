#include <iostream>
#include <memory>
#include <functional>
#include <unordered_map>
#include <atomic>
#include <optional>
#include <sys/socket.h>
#include <boost/asio.hpp>
#include <boost/lockfree/spsc_queue.hpp>
#include <fmt/core.h>
#include <xxhash.h>
#include <spdlog/spdlog.h>

#include "server.hpp"
#include "cell.hpp"
#include "notifier.hpp"
#include "protocol.hpp"

using boost::asio::ip::tcp;

thread_local unsigned int id = 0;
unsigned int flashmem::get_next_id() {
    return id++;
}

template<typename T>
flashmem::Mesh<T>::Mesh(unsigned int num_shards) : num_shards_(num_shards) {
    inboxes_.reserve(num_shards);
    inbox_flags_.reserve(num_shards);
    subscribers_.reserve(num_shards);
    subscribers_.resize(num_shards);

    for (unsigned int i = 0; i < num_shards; i++) {
        std::vector<std::unique_ptr<flashmem::LockFreeQueue<T>>> inbox;

        for (unsigned int j = 0; j < num_shards; j++) {
            inbox.push_back(std::make_unique<flashmem::LockFreeQueue<T>>());
        }

        inbox_flags_.push_back(std::make_unique<std::atomic<bool>>(false));
        inboxes_.push_back(std::move(inbox));
    }
}

template<typename T>
void flashmem::Mesh<T>::send(unsigned int origin, unsigned int destination, T message) {
    if (!inboxes_[destination][origin]->push(std::move(message))) {
        spdlog::debug("Failed to send message from {} to {}", origin, destination);
    }

    std::atomic_thread_fence(std::memory_order_seq_cst);

    if (inbox_flags_[destination]->load(std::memory_order_relaxed)) {
        // Queue is actively being drained
        return;
    }

    // Atomically compare and swap the flag. If already `true`, then another thread had already
    // notified `destination`'s subscriber.
    bool was_active = inbox_flags_[destination]->exchange(true, std::memory_order_acq_rel);

    if (!was_active && subscribers_[destination]) {
        subscribers_[destination]();
    }
}

template<typename T>
void flashmem::Mesh<T>::subscribe(unsigned int shard, std::function<void()> callback) {
    subscribers_[shard] = std::move(callback);
}

template<typename T>
std::vector<std::unique_ptr<flashmem::LockFreeQueue<T>>>& flashmem::Mesh<T>::get_inbox(unsigned int i) {
    return inboxes_[i];
}

template<typename T>
std::atomic<bool>& flashmem::Mesh<T>::get_flag(unsigned int i) {
    return *inbox_flags_[i];
}

template<typename T>
unsigned int flashmem::Mesh<T>::get_num_shards() {
    return num_shards_;
}


flashmem::TCPSocketHandler::TCPSocketHandler(
    flashmem::Mesh<std::unique_ptr<flashmem::Command>>& inbound_mesh,
    const flashmem::ShardMetadata& metadata,
    flashmem::Cell& cell,
    std::shared_ptr<flashmem::FMP> fmp
) : inbound_mesh_(inbound_mesh), metadata_(metadata), cell_(cell), fmp_(std::move(fmp)) {}

void flashmem::TCPSocketHandler::read_from_socket_async() {
    auto self(shared_from_this());

    fmp_->read([this, self](std::unique_ptr<flashmem::Command> command) {
        CommandRunner runner(metadata_.id, std::move(command), inbound_mesh_, cell_);

        // Request is parsed. If request is forwardable, forward it to the correct
        // Shard. Otherwise, execute the command on-shard and immediately write
        // back to the socket.
        if (!runner.try_forward()) {
            std::unique_ptr<flashmem::Result> result = runner.run();
            fmp_->write(std::move(result));
        }

        read_from_socket_async();
    });
}

void flashmem::QueueHandler::sync_read_all() {
    std::atomic<bool>& flag = get_flag();

    do {
        drain_queue();

        flag.store(false, std::memory_order_release);
        std::atomic_thread_fence(std::memory_order_seq_cst);

        if (is_queue_empty()) {
            return;
        }

        bool expected = false;
        if (flag.compare_exchange_strong(expected, true, std::memory_order_acq_rel)) {
            return;
        }
    } while (true);
}

flashmem::InboundQueueHandler::InboundQueueHandler(
    flashmem::Mesh<std::unique_ptr<flashmem::Command>>& inbound_mesh,
    flashmem::Mesh<std::unique_ptr<flashmem::Result>>& outbound_mesh,
    const flashmem::ShardMetadata& metadata,
    flashmem::Cell& cell
) : inbound_mesh_(inbound_mesh), outbound_mesh_(outbound_mesh), metadata_(metadata), cell_(cell) {}

std::atomic<bool>& flashmem::InboundQueueHandler::get_flag() const {
    return inbound_mesh_.get_flag(metadata_.id);
}

void flashmem::InboundQueueHandler::drain_queue() {
    auto& inbox = inbound_mesh_.get_inbox(metadata_.id);

    for (auto& q : inbox) {
        q->consume_all([this](std::unique_ptr<flashmem::Command> command) {
            CommandRunner runner(metadata_.id, std::move(command), inbound_mesh_, cell_);
            std::unique_ptr<flashmem::Result> result = runner.run();
            outbound_mesh_.send(metadata_.id, result->source_id, std::move(result));
        });
    }
}

bool flashmem::InboundQueueHandler::is_queue_empty() const {
    auto& inbox = inbound_mesh_.get_inbox(metadata_.id);

    for (const auto& q : inbox) {
        if (q->read_available() > 0) {
            return false;
        }
    }
    return true;
}

flashmem::EgressQueueHandler::EgressQueueHandler(
    flashmem::Mesh<std::unique_ptr<flashmem::Result>>& outbound_mesh,
    const flashmem::ShardMetadata& metadata,
    std::function<void(std::unique_ptr<flashmem::Result>)> connection_finder
) : outbound_mesh_(outbound_mesh), metadata_(metadata), connection_finder_(std::move(connection_finder)) {}

std::atomic<bool>& flashmem::EgressQueueHandler::get_flag() const {
    return outbound_mesh_.get_flag(metadata_.id);
}

void flashmem::EgressQueueHandler::drain_queue() {
    auto& egress = outbound_mesh_.get_inbox(metadata_.id);

    for (auto& q : egress) {
        q->consume_all([this](std::unique_ptr<flashmem::Result> result) {
            connection_finder_(std::move(result));
        });
    }
}

bool flashmem::EgressQueueHandler::is_queue_empty() const {
    auto& egress = outbound_mesh_.get_inbox(metadata_.id);

    for (const auto& q : egress) {
        if (q->read_available() > 0) {
            return false;
        }
    }
    return true;
}

void configure_acceptor(tcp::acceptor& acceptor) {
    acceptor.set_option(boost::asio::socket_base::reuse_address(true));
    int option_value_true = 1;
    setsockopt(acceptor.native_handle(), SOL_SOCKET, SO_REUSEPORT, &option_value_true, sizeof(option_value_true));
}

flashmem::Server::Server(
    flashmem::Mesh<std::unique_ptr<flashmem::Command>>& inbound_mesh,
    flashmem::Mesh<std::unique_ptr<flashmem::Result>>& outbound_mesh,
    flashmem::ShardMetadata metadata
) : metadata_(metadata), inbound_mesh_(inbound_mesh), outbound_mesh_(outbound_mesh), acceptor_(io_context_),
    request_notifier_(io_context_), egress_notifier_(io_context_), cell_(100) {
    tcp::endpoint endpoint(tcp::v4(), metadata_.port);
    acceptor_.open(endpoint.protocol());
    configure_acceptor(acceptor_);
    acceptor_.bind(endpoint);
    acceptor_.listen();
}

void flashmem::Server::run() {
    start_accepting();
    start_request_notifications();
    start_egress_notifications();
    io_context_.run();
}

void flashmem::Server::start_accepting() {
    acceptor_.async_accept(
        [this](boost::system::error_code ec, tcp::socket socket) {
            if (!ec) {
                unsigned int connection_id = get_next_id();
                // New connection, get a new connection id
                // Create an FMP that will own the socket - it will deserialize the incoming bytes into the Command type
                //  and serialize the Result type into the outgoing bytes.
                // Store the FMP along with the connection id to form a tuple
                // Create a TCPSocketHandler which will invoke the FMP to read from the socket, packing the data into a
                // Command object and executing that.
                // The command may be forwarded based on its hash key.
                // Once a Result is available, find the FMP associated with it using connection_id and write back to the socket.
                auto [fmp_it, inserted] = connections_.try_emplace(
                    connection_id,
                    std::make_shared<flashmem::FMP>(
                        metadata_.id,
                        connection_id,
                        std::move(socket),
                        [this, connection_id]() {
                            connections_.erase(connection_id);
                            spdlog::info("Destroying connection_id {}", connection_id);
                        }
                    )
                );
                if (inserted) {
                    spdlog::info("Accepted in shard {} with connection_id {}", metadata_.id, connection_id);
                    std::make_shared<flashmem::TCPSocketHandler>(inbound_mesh_,
                        metadata_, cell_, fmp_it->second)->read_from_socket_async();
                    start_accepting();
                }
            }
        }
    );
}

void flashmem::Server::notify_request() {
    request_notifier_.notify();
}

void flashmem::Server::notify_egress() {
    egress_notifier_.notify();
}

void flashmem::Server::start_request_notifications() {
    request_notifier_.async_wait([this](boost::system::error_code ec, std::size_t length) {
        if (!ec) {
            InboundQueueHandler handler(inbound_mesh_, outbound_mesh_, metadata_, cell_);
            handler.sync_read_all();
            start_request_notifications();
        }
    });
}

void flashmem::Server::start_egress_notifications() {
    egress_notifier_.async_wait([this](boost::system::error_code ec, std::size_t length) {
        if (!ec) {
            flashmem::EgressQueueHandler handler(outbound_mesh_, metadata_,
                [this](std::unique_ptr<flashmem::Result> result) {
                    auto it = connections_.find(result->connection_id);

                    if (it != connections_.end()) {
                        it->second->write(std::move(result));
                    }
                });
            handler.sync_read_all();
            start_egress_notifications();
        }
    });
}


flashmem::SharedNothingServer::SharedNothingServer(unsigned short port, unsigned int num_threads)
    : port_(port), inbound_mesh_(num_threads), outbound_mesh_(num_threads) {
    spdlog::info("Flashmem server starting on port {} with {} threads", port, num_threads);

    for (unsigned int i = 0; i < num_threads; i++) {
        std::shared_ptr<Server> server = std::make_shared<Server>(
            inbound_mesh_, outbound_mesh_, ShardMetadata { port_, i, num_threads, });

        inbound_mesh_.subscribe(i, [server]() {
            server->notify_request();
        });
        outbound_mesh_.subscribe(i, [server]() {
            server->notify_egress();
        });
        threads_.emplace_back([server, i]() {
            spdlog::info("Starting shard {}", i);
            server->run();
        });

        shards_.push_back(std::move(server));
    }
}

void flashmem::SharedNothingServer::join() {
    for (auto& thread : threads_) {
        if (thread.joinable()) {
            thread.join();
        }
    }
}


flashmem::CommandRunner::CommandRunner(
    unsigned int shard_id,
    std::unique_ptr<flashmem::Command> command,
    flashmem::Mesh<std::unique_ptr<flashmem::Command>>& inbound_mesh,
    flashmem::Cell& cell
) : shard_id_(shard_id), command_(std::move(command)), inbound_mesh_(inbound_mesh), cell_(cell) {}

unsigned int hash_key(const std::string& key, unsigned int num_shards) {
    XXH64_hash_t hash = XXH3_64bits(key.data(), key.size());

    return static_cast<unsigned int>(hash % num_shards);
}

bool flashmem::CommandRunner::try_forward() {
    if (command_->is_keyable() && !command_->arguments.empty()) {
        std::string key = *command_->arguments[0];
        unsigned int target_shard = hash_key(key, inbound_mesh_.get_num_shards());

        if (shard_id_ != target_shard) {
            spdlog::info("Forwarding [connection {}, request {}] from {} to {}",
                command_->connection_id, command_->request_id, command_->source_id, target_shard);
            inbound_mesh_.send(shard_id_, target_shard, std::move(command_));
            return true;
        }
    }

   return false;
}

std::unique_ptr<flashmem::Result> flashmem::CommandRunner::run() {
    // Command's life ends here
    if (command_->action == SET) {
        if (command_->arguments.size() == 2) {
            cell_.set(std::move(*command_->arguments[0]), std::move(*command_->arguments[1]));
            return std::make_unique<flashmem::Result>(
                command_->source_id,
                command_->connection_id,
                command_->request_id,
                1,
                std::string(),
                std::string_view()
            );
        }
    } else if (command_->action == GET) {
        if (command_->arguments.size() == 1) {
            std::optional<std::string_view> value = cell_.get(*command_->arguments[0]);

            if (value.has_value()) {
                return std::make_unique<flashmem::Result>(
                    command_->source_id,
                    command_->connection_id,
                    command_->request_id,
                    1,
                    "",
                    value.value()
                );
            }
        }
    }

    return std::make_unique<flashmem::Result>(
        command_->source_id,
        command_->connection_id,
        command_->request_id,
        0,
        "",
        ""
    );
}
