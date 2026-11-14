cmake_minimum_required(VERSION 3.28)
project(mq VERSION 0.1.0 LANGUAGES CXX)

set(CMAKE_EXPORT_COMPILE_COMMANDS ON)
set(CMAKE_CXX_STANDARD 23)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

option(MQ_BUILD_TESTS "Build mq unit/integration/interop tests" ON)
option(MQ_BUILD_BENCH "Build mq vs libzmq benchmarks" ON)
option(MQ_BUILD_EXAMPLES "Build mq examples" ON)
option(MQ_MESSAGE_POOL "Pool message bodies per thread (OFF: plain malloc/free)" ON)
set(MQ_SANITIZE "" CACHE STRING "Sanitizers to enable: '', 'address;undefined' or 'thread'")

list(APPEND CMAKE_MODULE_PATH "${CMAKE_CURRENT_SOURCE_DIR}/cmake")
include(MqWarnings)
include(MqSanitizers)

find_package(Threads REQUIRED)

add_subdirectory(src)

if(MQ_BUILD_TESTS OR MQ_BUILD_BENCH)
  find_package(cppzmq REQUIRED)
endif()

if(MQ_BUILD_TESTS)
  enable_testing()
  find_package(GTest REQUIRED)
  add_subdirectory(tests)
endif()

if(MQ_BUILD_BENCH)
  add_subdirectory(bench)
endif()

if(MQ_BUILD_EXAMPLES)
  add_subdirectory(examples)
endif()
