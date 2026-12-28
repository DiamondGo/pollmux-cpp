cmake_minimum_required(VERSION 3.20)
project(pollmux VERSION 0.1.0 LANGUAGES CXX)

set(POLLMUX_MAIN_PROJECT OFF)
if(CMAKE_SOURCE_DIR STREQUAL PROJECT_SOURCE_DIR)
  set(POLLMUX_MAIN_PROJECT ON)
endif()

option(POLLMUX_BUILD_TESTS "Build the tests" ${POLLMUX_MAIN_PROJECT})
option(POLLMUX_BUILD_TESTSERVER "Build pollmux-testserver" ${POLLMUX_MAIN_PROJECT})
set(POLLMUX_TLS "AUTO" CACHE STRING "TLS (https, wss) through OpenSSL: ON, OFF or AUTO")
set_property(CACHE POLLMUX_TLS PROPERTY STRINGS ON OFF AUTO)
set(POLLMUX_ASIO_TAG "asio-1-38-2" CACHE STRING "Asio release fetched when no system Asio is found")

# Asio (standalone, header-only): a system copy 1.28 or later, else fetched.
find_path(POLLMUX_ASIO_INCLUDE_DIR asio.hpp)
if(POLLMUX_ASIO_INCLUDE_DIR)
  file(STRINGS "${POLLMUX_ASIO_INCLUDE_DIR}/asio/version.hpp" _asio_ver REGEX "define ASIO_VERSION ")
  string(REGEX MATCH "[0-9]+" _asio_ver "${_asio_ver}")
  if(_asio_ver LESS 102800)
    message(STATUS "pollmux: system Asio ${_asio_ver} is older than 1.28; fetching ${POLLMUX_ASIO_TAG}")
    unset(POLLMUX_ASIO_INCLUDE_DIR CACHE)
    set(POLLMUX_ASIO_INCLUDE_DIR "")
  endif()
endif()
if(NOT POLLMUX_ASIO_INCLUDE_DIR)
  include(FetchContent)
  FetchContent_Declare(asio
    URL "https://github.com/chriskohlhoff/asio/archive/refs/tags/${POLLMUX_ASIO_TAG}.tar.gz"
    DOWNLOAD_EXTRACT_TIMESTAMP TRUE)
  FetchContent_MakeAvailable(asio)
  set(POLLMUX_ASIO_INCLUDE_DIR "${asio_SOURCE_DIR}/asio/include")
endif()
message(STATUS "pollmux: Asio from ${POLLMUX_ASIO_INCLUDE_DIR}")

find_package(Threads REQUIRED)

set(_pollmux_tls OFF)
if(NOT POLLMUX_TLS STREQUAL "OFF")
  if(POLLMUX_TLS STREQUAL "ON")
    find_package(OpenSSL REQUIRED)
  else()
    find_package(OpenSSL QUIET)
  endif()
  if(OpenSSL_FOUND)
    set(_pollmux_tls ON)
  endif()
endif()
message(STATUS "pollmux: TLS ${_pollmux_tls}")

add_library(pollmux
  src/base64.cpp
  src/client.cpp
  src/error.cpp
  src/http.cpp
  src/http_client.cpp
  src/http_server.cpp
  src/json.cpp
  src/log.cpp
  src/pipe.cpp
  src/protocol.cpp
  src/random.cpp
  src/reliable.cpp
  src/server.cpp
  src/sha1.cpp
  src/socket.cpp
  src/stream.cpp
  src/tcp_stream.cpp
  src/websocket.cpp
  src/yamux.cpp
)
add_library(pollmux::pollmux ALIAS pollmux)
target_compile_features(pollmux PUBLIC cxx_std_20)
target_include_directories(pollmux
  PUBLIC
    $<BUILD_INTERFACE:${PROJECT_SOURCE_DIR}/include>
    $<INSTALL_INTERFACE:include>)
target_include_directories(pollmux SYSTEM PUBLIC $<BUILD_INTERFACE:${POLLMUX_ASIO_INCLUDE_DIR}>)
target_compile_definitions(pollmux PUBLIC ASIO_NO_DEPRECATED)
target_link_libraries(pollmux PUBLIC Threads::Threads)
if(_pollmux_tls)
  target_compile_definitions(pollmux PUBLIC POLLMUX_HAS_TLS=1)
  target_link_libraries(pollmux PUBLIC OpenSSL::SSL OpenSSL::Crypto)
endif()
if(WIN32)
  target_compile_definitions(pollmux PUBLIC _WIN32_WINNT=0x0A00 WIN32_LEAN_AND_MEAN NOMINMAX)
  target_link_libraries(pollmux PUBLIC ws2_32 mswsock bcrypt)
  if(_pollmux_tls)
    target_link_libraries(pollmux PUBLIC crypt32)
  endif()
endif()
if(MSVC)
  target_compile_options(pollmux PRIVATE /W4 /permissive- /bigobj /utf-8)
  target_compile_options(pollmux PUBLIC /EHsc)
  target_compile_definitions(pollmux PRIVATE _CRT_SECURE_NO_WARNINGS)
else()
  target_compile_options(pollmux PRIVATE -Wall -Wextra -Wpedantic)
endif()

if(POLLMUX_BUILD_TESTS)
  enable_testing()
  add_subdirectory(tests)
endif()
if(POLLMUX_BUILD_TESTSERVER)
  add_subdirectory(tools)
endif()
