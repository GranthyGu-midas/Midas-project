cmake_minimum_required(VERSION 3.20)
if(CMAKE_SOURCE_DIR STREQUAL CMAKE_CURRENT_SOURCE_DIR)
  project(midas_strategy LANGUAGES CXX)
endif()
include(../CMakeLists.txt)

if(NOT TARGET midas_strategy_feed)
  add_subdirectory(feed)
endif()
