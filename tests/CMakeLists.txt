add_executable(pollmux_tests
  main.cpp
  test_client.cpp
  test_http.cpp
  test_interop.cpp
  test_server.cpp
  test_tls.cpp
  test_unit.cpp
  test_vectors.cpp
  test_yamux.cpp
)
target_link_libraries(pollmux_tests PRIVATE pollmux::pollmux)
target_compile_definitions(pollmux_tests PRIVATE POLLMUX_VECTORS_DIR="${PROJECT_SOURCE_DIR}/spec/vectors")
if(MSVC)
  target_compile_options(pollmux_tests PRIVATE /W4 /permissive- /bigobj /utf-8)
  target_compile_definitions(pollmux_tests PRIVATE _CRT_SECURE_NO_WARNINGS)
else()
  target_compile_options(pollmux_tests PRIVATE -Wall -Wextra -Wpedantic)
endif()

add_test(NAME pollmux_tests COMMAND pollmux_tests)

# The client tests against this library's own test server.
if(POLLMUX_BUILD_TESTSERVER)
  add_test(NAME pollmux_client_cpp_server COMMAND pollmux_tests client_)
  set_tests_properties(pollmux_client_cpp_server PROPERTIES
    ENVIRONMENT "POLLMUX_TESTSERVER=$<TARGET_FILE:pollmux-testserver>")
endif()

# Interop with the Go reference's yamux, when Go is installed.
find_program(POLLMUX_GO go)
if(POLLMUX_GO)
  set(_go_default ON)
else()
  set(_go_default OFF)
endif()
option(POLLMUX_GO_INTEROP "Build the Go interop peers and run the interop tests" ${_go_default})
if(POLLMUX_GO_INTEROP AND POLLMUX_GO)
  set(_peer "${CMAKE_CURRENT_BINARY_DIR}/yamux-peer${CMAKE_EXECUTABLE_SUFFIX}")
  add_custom_command(OUTPUT "${_peer}"
    COMMAND "${POLLMUX_GO}" build -o "${_peer}" .
    WORKING_DIRECTORY "${CMAKE_CURRENT_SOURCE_DIR}/interop/yamux-peer"
    DEPENDS interop/yamux-peer/main.go interop/yamux-peer/go.mod interop/yamux-peer/go.sum
    COMMENT "Building the Go yamux peer")
  add_custom_target(yamux_peer ALL DEPENDS "${_peer}")
  add_test(NAME pollmux_interop COMMAND pollmux_tests interop_)
  set_tests_properties(pollmux_interop PROPERTIES ENVIRONMENT "POLLMUX_YAMUX_PEER=${_peer}")

  # The Go reference's test server, for the client tests.
  set(POLLMUX_GO_REFERENCE "v0.2.6" CACHE STRING "Version of github.com/DiamondGo/pollmux to test against")
  set(_gobin "${CMAKE_CURRENT_BINARY_DIR}/gobin")
  set(_testserver "${_gobin}/pollmux-testserver${CMAKE_EXECUTABLE_SUFFIX}")
  add_custom_command(OUTPUT "${_testserver}"
    COMMAND "${CMAKE_COMMAND}" -E env "GOBIN=${_gobin}"
            "${POLLMUX_GO}" install "github.com/DiamondGo/pollmux/cmd/pollmux-testserver@${POLLMUX_GO_REFERENCE}"
    COMMENT "Installing the Go pollmux-testserver ${POLLMUX_GO_REFERENCE}")
  add_custom_target(pollmux_testserver ALL DEPENDS "${_testserver}")
  add_test(NAME pollmux_client_interop COMMAND pollmux_tests client_)
  set_tests_properties(pollmux_client_interop PROPERTIES ENVIRONMENT "POLLMUX_TESTSERVER=${_testserver}")
endif()
