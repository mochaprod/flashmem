#include <csignal>
#include <iostream>
#include <string>
#include <thread>
#include <mutex>
#include <queue>
#include <condition_variable>
#include <functional>
#include <optional>
#include <chrono>
#include <random>
#include <spdlog/spdlog.h>
#include <boost/lockfree/spsc_queue.hpp>

#include "lib.hpp"
#include "flashmem/cell.hpp"
#include "flashmem/server.hpp"

using RingBuffer = boost::lockfree::spsc_queue<int, boost::lockfree::capacity<100>>;

auto main() -> int {
  spdlog::set_pattern("[%H:%M:%S %z] [%n] [%^--%L--%$] [thread %t] %v");
  unsigned int cores = std::thread::hardware_concurrency();
  unsigned int mesh_size = cores * cores;

  flashmem::SharedNothingServer server(10011, cores);
  server.join();

  return 0;
}
