include(GoogleTest)

function(mq_add_test_suite name label)
  add_executable(${name} ${ARGN})
  target_link_libraries(${name} PRIVATE mq_internal GTest::gtest_main)
  target_include_directories(${name} PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
  mq_set_warnings(${name})
  gtest_discover_tests(${name}
    DISCOVERY_MODE PRE_TEST
    PROPERTIES LABELS ${label} TIMEOUT 60)
endfunction()

mq_add_test_suite(mq_unit_tests unit
  unit/test_message.cpp
  unit/test_ypipe.cpp
  unit/test_mailbox.cpp
  unit/test_reactor.cpp
  unit/test_address.cpp
  unit/test_zmtp.cpp
  unit/test_trie.cpp
  unit/test_pool.cpp
)

mq_add_test_suite(mq_integration_tests integration
  integration/test_reqrep.cpp
  integration/test_pubsub.cpp
  integration/test_lifecycle.cpp
)

mq_add_test_suite(mq_interop_tests interop
  interop/test_smoke_zmq.cpp
  interop/test_wire_golden.cpp
  interop/test_interop.cpp
)
target_link_libraries(mq_interop_tests PRIVATE cppzmq)

mq_add_test_suite(mq_coro_tests coro
  coro/test_coro.cpp
)
target_link_libraries(mq_coro_tests PRIVATE cppzmq)
