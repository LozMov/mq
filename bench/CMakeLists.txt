add_executable(mq_bench mq_bench.cpp)
target_link_libraries(mq_bench PRIVATE mq::mq cppzmq)
mq_set_warnings(mq_bench)

foreach(tool local_thr remote_thr local_lat remote_lat)
  add_executable(${tool} ${tool}.cpp)
  target_link_libraries(${tool} PRIVATE mq::mq cppzmq)
endforeach()

if(MQ_BUILD_TESTS)
  add_test(NAME bench_quick COMMAND mq_bench --quick)
  set_tests_properties(bench_quick PROPERTIES LABELS bench TIMEOUT 120)
endif()
