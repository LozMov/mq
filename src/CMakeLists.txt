add_library(mq STATIC
  error.cpp
  context.cpp
  socket.cpp
  poll.cpp
  core/signaler.cpp
  core/mailbox.cpp
  core/reactor.cpp
  core/io_thread.cpp
  core/context_impl.cpp
  core/pipe.cpp
  transport/address.cpp
  transport/tcp.cpp
  transport/listener.cpp
  transport/connecter.cpp
  zmtp/protocol.cpp
  zmtp/decoder.cpp
  zmtp/out_buffer.cpp
  zmtp/engine.cpp
  socket/socket_base.cpp
  socket/pub_sub.cpp
  socket/req_rep.cpp
  coro/event_loop.cpp
  util/msg_pool.cpp
)
add_library(mq::mq ALIAS mq)

target_sources(mq PUBLIC
  FILE_SET HEADERS
  BASE_DIRS ${PROJECT_SOURCE_DIR}/include
  FILES
    ${PROJECT_SOURCE_DIR}/include/mq/mq.hpp
    ${PROJECT_SOURCE_DIR}/include/mq/context.hpp
    ${PROJECT_SOURCE_DIR}/include/mq/error.hpp
    ${PROJECT_SOURCE_DIR}/include/mq/flags.hpp
    ${PROJECT_SOURCE_DIR}/include/mq/message.hpp
    ${PROJECT_SOURCE_DIR}/include/mq/options.hpp
    ${PROJECT_SOURCE_DIR}/include/mq/poll.hpp
    ${PROJECT_SOURCE_DIR}/include/mq/socket.hpp
    ${PROJECT_SOURCE_DIR}/include/mq/socket_type.hpp
    ${PROJECT_SOURCE_DIR}/include/mq/coro/task.hpp
    ${PROJECT_SOURCE_DIR}/include/mq/coro/event_loop.hpp
    ${PROJECT_SOURCE_DIR}/include/mq/coro/async_socket.hpp
)

# Internal headers are addressed as "core/...", "zmtp/..." etc. Tests use them too.
target_include_directories(mq PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
target_compile_features(mq PUBLIC cxx_std_23)
target_link_libraries(mq PUBLIC Threads::Threads)
target_compile_definitions(mq PRIVATE MQ_MESSAGE_POOL=$<BOOL:${MQ_MESSAGE_POOL}>)
mq_set_warnings(mq)

# Interface target giving white-box tests access to the internal headers.
add_library(mq_internal INTERFACE)
target_include_directories(mq_internal INTERFACE ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(mq_internal INTERFACE mq)
target_compile_definitions(mq_internal INTERFACE MQ_MESSAGE_POOL=$<BOOL:${MQ_MESSAGE_POOL}>)
