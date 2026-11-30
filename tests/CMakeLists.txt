# Four freshly implemented presentation suites; no legacy test targets.
find_package(Python3 REQUIRED COMPONENTS Interpreter)
# Keep the manual console only as a fixture for existing wire-protocol tests.
add_executable(gateway_client support/order_console.cpp)
target_link_libraries(gateway_client PRIVATE marketlab_order_link marketlab_runtime)
target_compile_options(gateway_client PRIVATE -Wall -Wextra -Wpedantic)
add_executable(strategy_core_tests strategy/core.cpp)
target_include_directories(strategy_core_tests PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}")
target_link_libraries(strategy_core_tests PRIVATE midas_strategy)
target_compile_options(strategy_core_tests PRIVATE -Wall -Wextra -Wpedantic)
add_test(NAME strategy_core COMMAND strategy_core_tests "${CMAKE_BINARY_DIR}/strategy-core-results")
set_tests_properties(strategy_core PROPERTIES TIMEOUT 30 LABELS "strategy;correctness")
add_test(NAME strategy_process
  COMMAND "${Python3_EXECUTABLE}" -B "${CMAKE_CURRENT_SOURCE_DIR}/strategy/process.py"
    "$<TARGET_FILE_DIR:market_strategy>" "${CMAKE_BINARY_DIR}/strategy-process-results")
set_tests_properties(strategy_process PROPERTIES TIMEOUT 180 RUN_SERIAL TRUE
  LABELS "strategy;gateway;publisher;recovery;integration")
add_executable(chronoflow_core_tests chronoflow/core.cpp)
target_link_libraries(chronoflow_core_tests PRIVATE midas_chronoflow marketlab_matching_core)
target_compile_options(chronoflow_core_tests PRIVATE -Wall -Wextra -Wpedantic)
add_test(NAME chronoflow_core
  COMMAND chronoflow_core_tests "${CMAKE_BINARY_DIR}/chronoflow-core-results")
set_tests_properties(chronoflow_core PROPERTIES TIMEOUT 60 LABELS "chronoflow;recovery;correctness")
add_test(NAME chronoflow_process
  COMMAND "${Python3_EXECUTABLE}" "${CMAKE_CURRENT_SOURCE_DIR}/chronoflow/process.py"
    "$<TARGET_FILE_DIR:market_chronoflow>" "${CMAKE_BINARY_DIR}/chronoflow-process-results")
set_tests_properties(chronoflow_process PROPERTIES TIMEOUT 180 RUN_SERIAL TRUE
  LABELS "chronoflow;router;recovery;integration")
set(MARKETLAB_TEST_OUTPUT_DIR "${CMAKE_BINARY_DIR}" CACHE PATH
  "Root for test logs and persisted data; use a Linux filesystem for sustained I/O tests")
foreach(component engine gateway publisher integration)
  add_executable(demo_${component}_tests ${component}/suite.cpp)
  target_include_directories(demo_${component}_tests PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}")
  target_compile_options(demo_${component}_tests PRIVATE -Wall -Wextra -Wpedantic)
  if(component STREQUAL "engine")
    target_link_libraries(demo_${component}_tests PRIVATE marketlab_matching_core)
  elseif(component STREQUAL "integration")
    target_link_libraries(demo_${component}_tests PRIVATE marketlab_order_link midas_strategy_feed)
  else()
    target_link_libraries(demo_${component}_tests PRIVATE marketlab_order_link marketlab_market_data_link)
  endif()
  add_dependencies(demo_${component}_tests market_gateway market_matching_engine market_engine_router market_broadcast)
  add_test(NAME demo_${component}
    COMMAND "${Python3_EXECUTABLE}" "${CMAKE_CURRENT_SOURCE_DIR}/run.py" ${component}
      --build-dir "$<TARGET_FILE_DIR:demo_${component}_tests>"
      --output "${MARKETLAB_TEST_OUTPUT_DIR}/demo-results")
  set_tests_properties(demo_${component} PROPERTIES TIMEOUT 180 RUN_SERIAL TRUE LABELS "demo;${component};correctness;performance")
endforeach()
add_custom_target(demo_tests DEPENDS demo_engine_tests demo_gateway_tests demo_publisher_tests demo_integration_tests)
add_executable(snapshot_contention_benchmark EXCLUDE_FROM_ALL engine/snapshot_contention.cpp)
target_include_directories(snapshot_contention_benchmark PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}")
target_link_libraries(snapshot_contention_benchmark PRIVATE marketlab_matching_core)
target_compile_options(snapshot_contention_benchmark PRIVATE -Wall -Wextra -Wpedantic)
add_executable(snapshot_mailbox_tests engine/snapshot_mailbox.cpp)
target_include_directories(snapshot_mailbox_tests PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}")
target_link_libraries(snapshot_mailbox_tests PRIVATE marketlab_matching_core)
target_compile_options(snapshot_mailbox_tests PRIVATE -Wall -Wextra -Wpedantic)
add_dependencies(demo_tests snapshot_mailbox_tests)
add_test(NAME snapshot_mailbox COMMAND snapshot_mailbox_tests "${MARKETLAB_TEST_OUTPUT_DIR}/mailbox-results")
set_tests_properties(snapshot_mailbox PROPERTIES TIMEOUT 30 LABELS "engine;concurrency;correctness")
file(GENERATE OUTPUT "${CMAKE_RUNTIME_OUTPUT_DIRECTORY}/demo-build.json"
  CONTENT "{\"compiler\":\"${CMAKE_CXX_COMPILER_ID} ${CMAKE_CXX_COMPILER_VERSION}\",\"build_type\":\"${CMAKE_BUILD_TYPE}\",\"cxx_standard\":20}\n")

add_executable(persistence_tests recovery/suite.cpp)
target_link_libraries(persistence_tests PRIVATE marketlab_matching_core)
target_compile_options(persistence_tests PRIVATE -Wall -Wextra -Wpedantic)
add_test(NAME persistence_correctness COMMAND persistence_tests "${MARKETLAB_TEST_OUTPUT_DIR}/recovery-results")
set_tests_properties(persistence_correctness PROPERTIES TIMEOUT 60 LABELS "engine;recovery;correctness")
add_dependencies(demo_tests persistence_tests)

add_executable(persistence_optimization_tests recovery/optimizations.cpp)
target_link_libraries(persistence_optimization_tests PRIVATE marketlab_matching_core)
target_compile_options(persistence_optimization_tests PRIVATE -Wall -Wextra -Wpedantic)
add_test(NAME persistence_optimizations
  COMMAND persistence_optimization_tests "${MARKETLAB_TEST_OUTPUT_DIR}/optimization-results")
set_tests_properties(persistence_optimizations PROPERTIES TIMEOUT 60 LABELS "engine;recovery;correctness")
add_dependencies(demo_tests persistence_optimization_tests)

add_executable(recovery_process_test recovery/process.cpp)
target_include_directories(recovery_process_test PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}")
target_link_libraries(recovery_process_test PRIVATE marketlab_order_link marketlab_market_data_link)
target_compile_options(recovery_process_test PRIVATE -Wall -Wextra -Wpedantic)
add_dependencies(recovery_process_test market_matching_engine market_gateway market_broadcast)
add_dependencies(demo_tests recovery_process_test)
add_test(NAME recovery_process COMMAND recovery_process_test "$<TARGET_FILE_DIR:market_matching_engine>" "${MARKETLAB_TEST_OUTPUT_DIR}/recovery-results")
set_tests_properties(recovery_process PROPERTIES TIMEOUT 60 RUN_SERIAL TRUE LABELS "engine;recovery;integration;correctness")

add_subdirectory(recovery/bench)
add_executable(bpt_tests bpt/suite.cpp)
target_link_libraries(bpt_tests PRIVATE marketlab_bpt marketlab_order_link)
target_compile_options(bpt_tests PRIVATE -Wall -Wextra -Wpedantic)
add_test(NAME bpt_correctness_concurrency_stress COMMAND bpt_tests "${MARKETLAB_TEST_OUTPUT_DIR}/bpt-results" 300000)
set_tests_properties(bpt_correctness_concurrency_stress PROPERTIES TIMEOUT 180 LABELS "bpt;concurrency;correctness;performance")
add_executable(bpt_cache_concurrency_benchmark bpt/cache_concurrency_benchmark.cpp)
target_link_libraries(bpt_cache_concurrency_benchmark PRIVATE marketlab_bpt marketlab_order_link)
target_compile_options(bpt_cache_concurrency_benchmark PRIVATE -Wall -Wextra -Wpedantic)
add_test(NAME bpt_cache_control_correctness
  COMMAND bpt_cache_concurrency_benchmark "${MARKETLAB_TEST_OUTPUT_DIR}/bpt-cache-control-results" verify)
set_tests_properties(bpt_cache_control_correctness PROPERTIES TIMEOUT 180 LABELS "bpt;concurrency;correctness")
option(MARKETLAB_BUILD_SQLITE_BENCHMARK "Build the optional SQLite index comparison (tests only)" OFF)
if(MARKETLAB_BUILD_SQLITE_BENCHMARK)
  find_package(SQLite3 REQUIRED)
  add_executable(bpt_sqlite_benchmark bpt/sqlite_benchmark.cpp)
  target_link_libraries(bpt_sqlite_benchmark PRIVATE marketlab_bpt marketlab_order_link SQLite::SQLite3)
  target_compile_options(bpt_sqlite_benchmark PRIVATE -Wall -Wextra -Wpedantic)
  add_test(NAME bpt_sqlite_comparison_correctness
    COMMAND bpt_sqlite_benchmark "${MARKETLAB_TEST_OUTPUT_DIR}/bpt-sqlite-verify" verify 12000 300)
  set_tests_properties(bpt_sqlite_comparison_correctness PROPERTIES TIMEOUT 90 LABELS "bpt;correctness")
endif()
add_executable(trade_history_tests bpt/history.cpp)
target_link_libraries(trade_history_tests PRIVATE marketlab_matching_core)
add_test(NAME trade_history_correctness COMMAND trade_history_tests "${MARKETLAB_TEST_OUTPUT_DIR}/history-results")
set_tests_properties(trade_history_correctness PROPERTIES TIMEOUT 90 LABELS "bpt;recovery;correctness")
add_test(NAME trade_history_process
  COMMAND "${Python3_EXECUTABLE}" "${CMAKE_CURRENT_SOURCE_DIR}/bpt/process.py"
    "$<TARGET_FILE_DIR:market_matching_engine>" "${MARKETLAB_TEST_OUTPUT_DIR}/history-process-results")
set_tests_properties(trade_history_process PROPERTIES TIMEOUT 180 RUN_SERIAL TRUE LABELS "bpt;recovery;integration")
add_test(NAME planned_restart_process
  COMMAND "${Python3_EXECUTABLE}" "${CMAKE_CURRENT_SOURCE_DIR}/restart/process.py"
    "$<TARGET_FILE_DIR:market_matching_engine>" "${MARKETLAB_TEST_OUTPUT_DIR}/restart-results")
set_tests_properties(planned_restart_process PROPERTIES TIMEOUT 240 RUN_SERIAL TRUE
  LABELS "engine;router;recovery;integration;performance")
add_executable(replication_tests restart/replication.cpp)
target_link_libraries(replication_tests PRIVATE marketlab_matching_core)
target_compile_options(replication_tests PRIVATE -Wall -Wextra -Wpedantic)
add_test(NAME replication_correctness COMMAND replication_tests "${MARKETLAB_TEST_OUTPUT_DIR}/replication-results")
set_tests_properties(replication_correctness PROPERTIES TIMEOUT 30 LABELS "engine;recovery;correctness")
add_dependencies(demo_tests replication_tests market_engine_router)
add_executable(trade_history_benchmark EXCLUDE_FROM_ALL bpt/history_benchmark.cpp)
target_link_libraries(trade_history_benchmark PRIVATE marketlab_matching_core)

# Build standalone checks/experiments alongside all ordinary default targets.
add_custom_target(test_extras DEPENDS persistence_benchmarks
  snapshot_contention_benchmark trade_history_benchmark)
add_test(NAME test_runner_correctness
  COMMAND "${Python3_EXECUTABLE}" "${CMAKE_CURRENT_SOURCE_DIR}/runner/test_run_all.py")
set_tests_properties(test_runner_correctness PROPERTIES TIMEOUT 30 LABELS "runner;correctness")
add_test(NAME client_reconnect_process
  COMMAND "${Python3_EXECUTABLE}" -B "${CMAKE_CURRENT_SOURCE_DIR}/client/process.py"
    "$<TARGET_FILE_DIR:gateway_client>" "${MARKETLAB_TEST_OUTPUT_DIR}/client-reconnect-results")
set_tests_properties(client_reconnect_process PROPERTIES TIMEOUT 120 RUN_SERIAL TRUE
  LABELS "client;publisher;integration;correctness")
add_dependencies(demo_tests gateway_client)

add_executable(coinbase_semantics_tests coinbase/semantics.cpp)
target_link_libraries(coinbase_semantics_tests PRIVATE marketlab_matching_core)
target_compile_options(coinbase_semantics_tests PRIVATE -Wall -Wextra -Wpedantic)
add_test(NAME coinbase_semantics COMMAND coinbase_semantics_tests "${MARKETLAB_TEST_OUTPUT_DIR}/coinbase-results")
set_tests_properties(coinbase_semantics PROPERTIES TIMEOUT 90 LABELS "engine;recovery;correctness")
add_test(NAME coinbase_process
  COMMAND "${Python3_EXECUTABLE}" -B "${CMAKE_CURRENT_SOURCE_DIR}/coinbase/process.py"
    "$<TARGET_FILE_DIR:market_matching_engine>" "${MARKETLAB_TEST_OUTPUT_DIR}/coinbase-process-results")
set_tests_properties(coinbase_process PROPERTIES TIMEOUT 150 RUN_SERIAL TRUE LABELS "client;publisher;recovery;integration;correctness")
