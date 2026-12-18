cmake_minimum_required(VERSION 3.16)
project(linux_shm_ring_ipc LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

add_executable(shm_ring_ipc src/main.cpp)
target_include_directories(shm_ring_ipc PRIVATE include)
target_link_libraries(shm_ring_ipc PRIVATE rt pthread)
target_compile_options(shm_ring_ipc PRIVATE -Wall -Wextra -Wpedantic -O2)

enable_testing()
add_test(
  NAME shm_ring_bench
  COMMAND shm_ring_ipc bench --messages 20000 --size 1024 --capacity 32
)
set_tests_properties(shm_ring_bench PROPERTIES PASS_REGULAR_EXPRESSION "verified=20000")
