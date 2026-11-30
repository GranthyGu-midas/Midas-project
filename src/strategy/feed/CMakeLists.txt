add_library(midas_strategy_feed STATIC subscriber.cpp recovery.cpp)
target_link_libraries(midas_strategy_feed PUBLIC marketlab_market_data_link)
target_compile_options(midas_strategy_feed PRIVATE -Wall -Wextra -Wpedantic)
