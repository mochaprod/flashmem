cmake_minimum_required(VERSION 3.14)

include(cmake/prelude.cmake)

project(
    flashmem
    VERSION 0.1.0
    DESCRIPTION "Lightning fast in-memory sotre"
    HOMEPAGE_URL "https://example.com/"
    LANGUAGES CXX
)

include(cmake/project-is-top-level.cmake)
include(cmake/variables.cmake)

# ---- Declare library ----

add_library(
    flashmem_lib OBJECT
    source/lib.cpp
    source/flashmem/cell.cpp
    source/flashmem/server.cpp
    source/flashmem/notifier.cpp
    source/flashmem/protocol.cpp
    source/flashmem/debug.cpp
)

target_include_directories(
    flashmem_lib ${warning_guard}
    PUBLIC
    "\$<BUILD_INTERFACE:${PROJECT_SOURCE_DIR}/source>"
)

target_compile_features(flashmem_lib PUBLIC cxx_std_20)

find_package(fmt CONFIG REQUIRED)
find_package(spdlog CONFIG REQUIRED)
find_package(xxHash CONFIG REQUIRED)
find_package(Boost REQUIRED COMPONENTS lockfree asio)

# ---- Declare executable ----

add_executable(flashmem_exe source/main.cpp)
add_executable(flashmem::exe ALIAS flashmem_exe)

set_property(TARGET flashmem_exe PROPERTY OUTPUT_NAME flashmem)

target_compile_features(flashmem_exe PRIVATE cxx_std_20)

target_include_directories(flashmem_exe PUBLIC ${Boost_INCLUDE_DIRS})

target_link_libraries(flashmem_exe PRIVATE
  flashmem_lib
  fmt::fmt
  spdlog::spdlog
  Boost::lockfree)

target_include_directories(flashmem_lib PUBLIC ${Boost_INCLUDE_DIRS})
target_link_libraries(flashmem_lib PRIVATE
  fmt::fmt
  Boost::asio
  xxHash::xxhash
  spdlog::spdlog)

# ---- Install rules ----

if(NOT CMAKE_SKIP_INSTALL_RULES)
  include(cmake/install-rules.cmake)
endif()

# ---- Developer mode ----

if(NOT flashmem_DEVELOPER_MODE)
  return()
elseif(NOT PROJECT_IS_TOP_LEVEL)
  message(
      AUTHOR_WARNING
      "Developer mode is intended for developers of flashmem"
  )
endif()

include(cmake/dev-mode.cmake)
