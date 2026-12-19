cmake_minimum_required(VERSION 3.16)
project(MultithreadedTaskScheduler LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release)
endif()

set(THREADS_PREFER_PTHREAD_FLAG ON)
find_package(Threads REQUIRED)

add_executable(task_scheduler src/main.cpp)
target_include_directories(task_scheduler PRIVATE include)
target_link_libraries(task_scheduler PRIVATE Threads::Threads)

add_executable(scheduler_bench bench/benchmark.cpp)
target_include_directories(scheduler_bench PRIVATE include)
target_compile_options(scheduler_bench PRIVATE -Wall -Wextra)
target_link_libraries(scheduler_bench PRIVATE Threads::Threads)
