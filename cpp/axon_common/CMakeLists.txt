# axon_common -- code shared by every C++ service in the repo.
#
#   axon::common  core::Decimal (Price / Qty), header-only. The market data
#                 service publishes prices in it and the engine trades in it,
#                 so a price read off the shared memory feed goes straight
#                 into an order with no conversion.
#   axon::log     the logging layer (NanoLog underneath), in log/.
#
# Used with add_subdirectory(../axon_common axon_common) from each service.
if(TARGET axon_common)
  return()
endif()

cmake_minimum_required(VERSION 3.24)

add_library(axon_common INTERFACE)
add_library(axon::common ALIAS axon_common)
target_include_directories(axon_common INTERFACE
  $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
)
target_compile_features(axon_common INTERFACE cxx_std_20)

add_subdirectory(log)
