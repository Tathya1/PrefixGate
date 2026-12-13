cmake_minimum_required(VERSION 3.20)
project(prefixgate LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE RelWithDebInfo)
endif()

option(PG_SANITIZE "Build with AddressSanitizer + UndefinedBehaviorSanitizer" OFF)
option(PG_WERROR "Treat warnings as errors" ON)

add_compile_options(-Wall -Wextra -Wpedantic -Wshadow -Wconversion -Wno-sign-conversion)
if(PG_WERROR)
  add_compile_options(-Werror)
endif()
if(PG_SANITIZE)
  add_compile_options(-fsanitize=address,undefined -fno-omit-frame-pointer)
  add_link_options(-fsanitize=address,undefined)
endif()

add_library(pgcore STATIC
  src/http.cpp
  src/prefix_index.cpp
  src/prompt.cpp
  src/chunked.cpp
  src/usage.cpp
  src/limits.cpp
  src/health.cpp
  src/idempotency.cpp
  src/wal.cpp
  src/ledger.cpp
  src/router.cpp
  src/net.cpp
  src/gateway.cpp)
target_include_directories(pgcore PUBLIC src)
# Vendored nlohmann/json 3.11.3 (MIT), as a system include so its warnings don't trip -Werror.
target_include_directories(pgcore SYSTEM PUBLIC third_party)

add_executable(prefixgate src/main.cpp)
target_link_libraries(prefixgate PRIVATE pgcore)

enable_testing()
add_executable(unit_tests
  tests/unit/test_main.cpp
  tests/unit/test_http.cpp
  tests/unit/test_router.cpp
  tests/unit/test_prefix_index.cpp
  tests/unit/test_prompt.cpp
  tests/unit/test_usage.cpp
  tests/unit/test_limits.cpp
  tests/unit/test_health.cpp
  tests/unit/test_idempotency.cpp
  tests/unit/test_wal.cpp)
target_link_libraries(unit_tests PRIVATE pgcore)
add_test(NAME unit COMMAND unit_tests)

find_package(Python3 COMPONENTS Interpreter)
if(Python3_FOUND)
  add_test(NAME integration
           COMMAND ${Python3_EXECUTABLE} -m unittest discover -s ${CMAKE_SOURCE_DIR}/tests/integration -v)
  set_tests_properties(integration PROPERTIES ENVIRONMENT "PREFIXGATE_BIN=$<TARGET_FILE:prefixgate>" TIMEOUT 180)
endif()
