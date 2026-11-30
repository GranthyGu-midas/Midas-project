cmake_minimum_required(VERSION 3.20)
if(CMAKE_SOURCE_DIR STREQUAL CMAKE_CURRENT_SOURCE_DIR)
  project(midas_strategy LANGUAGES CXX)
endif()
include(../CMakeLists.txt)

if(NOT TARGET midas_strategy_feed)
  add_subdirectory(feed)
endif()
add_library(midas_strategy STATIC
  config.cpp account.cpp gateway.cpp runner.cpp performance.cpp replay_control.cpp
  strategies/strategy.cpp strategies/twap.cpp
  strategies/maker.cpp strategies/imbalance.cpp)
target_link_libraries(midas_strategy PUBLIC midas_strategy_feed marketlab_order_link)
target_compile_options(midas_strategy PRIVATE -Wall -Wextra -Wpedantic)
add_executable(market_strategy main.cpp)
target_link_libraries(market_strategy PRIVATE midas_strategy)
target_compile_options(market_strategy PRIVATE -Wall -Wextra -Wpedantic)
