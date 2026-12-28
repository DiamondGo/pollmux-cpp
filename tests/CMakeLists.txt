add_executable(pollmux_tests
  main.cpp
  test_unit.cpp
  test_vectors.cpp
)
target_link_libraries(pollmux_tests PRIVATE pollmux::pollmux)
target_compile_definitions(pollmux_tests PRIVATE POLLMUX_VECTORS_DIR="${PROJECT_SOURCE_DIR}/spec/vectors")
if(MSVC)
  target_compile_options(pollmux_tests PRIVATE /W4 /permissive- /bigobj /utf-8)
else()
  target_compile_options(pollmux_tests PRIVATE -Wall -Wextra -Wpedantic)
endif()

add_test(NAME pollmux_tests COMMAND pollmux_tests)
