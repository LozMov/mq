# Global sanitizer switch. Applied to every target defined after inclusion.
if(MQ_SANITIZE)
  string(REPLACE ";" "," _mq_san "${MQ_SANITIZE}")
  message(STATUS "mq: enabling sanitizers: ${_mq_san}")
  add_compile_options(-fsanitize=${_mq_san} -fno-omit-frame-pointer -g)
  add_link_options(-fsanitize=${_mq_san})
endif()
