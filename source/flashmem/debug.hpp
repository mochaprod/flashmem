#pragma once

#include <iostream>
#include <memory>
#include <functional>
#include <vector>
#include <spdlog/spdlog.h>

#include "server.hpp"

namespace flashmem {

class DebugServer {
private:
    std::vector<flashmem::Server*> servers_;
public:
    DebugServer();
};

}
