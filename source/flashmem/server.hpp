#pragma once

#include <iostream>
#include <memory>
#include <functional>
#include <atomic>
#include <unordered_map>
#include <spdlog/spdlog.h>
#include <boost/asio.hpp>
#include <boost/lockfree/spsc_queue.hpp>

#include "cell.hpp"
#include "notifier.hpp"
#include "protocol.hpp"


using boost::asio::ip::tcp;

namespace flashmem {

template<typename T>
using LockFreeQueue = boost::lockfree::spsc_queue<T, boost::lockfree::capacity<4096>>;

unsigned int get_next_id();

struct ShardMetadata {
    unsigned int port;
    unsigned int id;
    unsigned int num_shards;
};

template<typename T>
class Mesh {
private:
    std::vector<std::unique_ptr<std::atomic<bool>>> inbox_flags_;
    std::vector<std::vector<std::unique_ptr<LockFreeQueue<T>>>> inboxes_;
    std::vector<std::function<void()>> subscribers_;
    unsigned int num_shards_;

public:
    Mesh(unsigned int num_shards);
    void send(unsigned int origin, unsigned int destination, T message);
    void subscribe(unsigned int shard, std::function<void()> callback);
    std::vector<std::unique_ptr<LockFreeQueue<T>>>& get_inbox(unsigned int i);
    std::atomic<bool>& get_flag(unsigned int i);

    unsigned int get_num_shards();
};

// Handles socket reads. Use enabled_shared_from_this for the handler to survive in
// async context. Holds a buffer for data to be read into.
class TCPSocketHandler : public std::enable_shared_from_this<TCPSocketHandler> {
public:
    TCPSocketHandler(
        flashmem::Mesh<std::unique_ptr<flashmem::Command>>& inbound_mesh_,
        const ShardMetadata& metadata,
        Cell& cell,
        std::shared_ptr<flashmem::FMP> fmp
    );
    void read_from_socket_async();
private:
    flashmem::Mesh<std::unique_ptr<flashmem::Command>>& inbound_mesh_;
    const ShardMetadata& metadata_;
    Cell& cell_;
    std::shared_ptr<flashmem::FMP> fmp_;
};

class QueueHandler {
public:
    virtual std::atomic<bool>& get_flag() const = 0;
    virtual void drain_queue() = 0;
    virtual bool is_queue_empty() const = 0;
    void sync_read_all();
    virtual ~QueueHandler() = default;
};

// Handles reads from a queue. Not async.
class InboundQueueHandler : public QueueHandler {
public:
    InboundQueueHandler(flashmem::Mesh<std::unique_ptr<flashmem::Command>>& inbound_mesh,
        flashmem::Mesh<std::unique_ptr<flashmem::Result>>& outbound_mesh,
        const ShardMetadata& metadata, Cell& cell);
    std::atomic<bool>& get_flag() const override;
    void drain_queue() override;
    bool is_queue_empty() const override;
private:
    flashmem::Mesh<std::unique_ptr<flashmem::Command>>& inbound_mesh_;
    flashmem::Mesh<std::unique_ptr<flashmem::Result>>& outbound_mesh_;
    const ShardMetadata& metadata_;
    Cell& cell_;
};

class EgressQueueHandler : public QueueHandler {
private:
    flashmem::Mesh<std::unique_ptr<flashmem::Result>>& outbound_mesh_;
    const ShardMetadata& metadata_;
    std::function<void(std::unique_ptr<flashmem::Result>)> connection_finder_;
public:
    EgressQueueHandler(flashmem::Mesh<std::unique_ptr<flashmem::Result>>& outbound_mesh,
        const ShardMetadata& metadata, std::function<void(std::unique_ptr<flashmem::Result>)>);
    std::atomic<bool>& get_flag() const override;
    void drain_queue() override;
    bool is_queue_empty() const override;
};

class Server {
public:
    Server(Mesh<std::unique_ptr<flashmem::Command>>& inbound_mesh,
        Mesh<std::unique_ptr<flashmem::Result>>& outbound_mesh, ShardMetadata metadata);

    /**
     * Start the event loop and create pipes
     */
    void run();
    void notify_request();
    void notify_egress();
private:
    const ShardMetadata metadata_;

    Mesh<std::unique_ptr<flashmem::Command>>& inbound_mesh_;
    Mesh<std::unique_ptr<flashmem::Result>>& outbound_mesh_;

    // TCP socket handler
    boost::asio::io_context io_context_;
    tcp::acceptor acceptor_;

    // Async stream
    Notifier request_notifier_;
    Notifier egress_notifier_;

    // Data
    Cell cell_;

    std::unordered_map<unsigned int, std::shared_ptr<flashmem::FMP>> connections_;

    void start_accepting();

    void start_request_notifications();
    void start_egress_notifications();
};

class SharedNothingServer {
private:
    unsigned short port_;
    Mesh<std::unique_ptr<flashmem::Command>> inbound_mesh_;
    Mesh<std::unique_ptr<flashmem::Result>> outbound_mesh_;
    std::vector<std::shared_ptr<Server>> shards_;
    std::vector<std::thread> threads_;
public:
    SharedNothingServer(unsigned short port, unsigned int num_threads);
    void join();
};

class CommandRunner {
private:
    unsigned int shard_id_;
    std::unique_ptr<flashmem::Command> command_;
    flashmem::Mesh<std::unique_ptr<flashmem::Command>>& inbound_mesh_;
    flashmem::Cell& cell_;

public:
    CommandRunner(
        unsigned int shard_id,
        std::unique_ptr<flashmem::Command> command,
        flashmem::Mesh<std::unique_ptr<flashmem::Command>>& inbound_mesh,
        flashmem::Cell& cell
    );

    /**
     * Try to forward a command to another Shard if the hash key does not map to
     * the current shard.
     */
    bool try_forward();

    /**
     * Execute the command using the current shard's resources
     */
    std::unique_ptr<flashmem::Result> run();
};

}
