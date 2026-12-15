# axon_log -- the logging layer shared by every C++ service in the repo.
#
# NanoLog (C++17 mode) underneath: a log call copies its arguments in binary
# into a thread-local staging buffer (~10ns) and a background thread compresses
# them to disk. The files are binary; read them with the decompressor built
# here:
#
#   nanolog_decompressor decompress logs/engine_2026-12-13.log
#
# Added by ../CMakeLists.txt (axon_common), which each service pulls in. The guard
# lets two services in one build tree share a single copy.
if(TARGET axon_log)
  return()
endif()

cmake_minimum_required(VERSION 3.24)

include(FetchContent)

# Pinned: upstream has not moved since 2020, and the patches below are written
# against this exact tree. To build offline, point
# FETCHCONTENT_SOURCE_DIR_NANOLOG at an unpacked copy of the same commit.
FetchContent_Declare(nanolog
  URL https://github.com/PlatformLab/NanoLog/archive/2a94d70f9d1db4da416053b1b926387fa068a59b.tar.gz
  URL_HASH SHA256=b40fe916530671f1b450e75a75a53657cbe060f369916ec435c743cf020dd5ef
  # NanoLog has no CMakeLists; populate only.
  SOURCE_SUBDIR do-not-add
)
FetchContent_MakeAvailable(nanolog)
set(_nl_rt "${nanolog_SOURCE_DIR}/runtime")

# Patches, applied in place (the runtime sources include Config.h with quotes,
# so a shadow copy on the include path would not win). Each is idempotent.
function(_axon_nanolog_patch file from to)
  file(READ "${_nl_rt}/${file}" _text)
  string(FIND "${_text}" "${to}" _already)
  if(_already EQUAL -1)
    string(FIND "${_text}" "${from}" _at)
    if(_at EQUAL -1)
      message(FATAL_ERROR "NanoLog patch for ${file} no longer applies: '${from}' not found")
    endif()
    string(REPLACE "${from}" "${to}" _text "${_text}")
    file(WRITE "${_nl_rt}/${file}" "${_text}")
  endif()
endfunction()

# 1. Upstream opens ./compressedLog at static-init time in every process that
#    links it, before anyone can call setLogFile. Open /dev/null instead.
_axon_nanolog_patch(Config.h
  "DEFAULT_LOG_FILE[] = \"./compressedLog\""
  "DEFAULT_LOG_FILE[] = \"/dev/null\"")
#    ...which O_NOATIME refuses (EPERM) to anyone but the file's owner. It
#    only saves an atime update that relatime mounts mostly skip anyway.
_axon_nanolog_patch(Config.h
  "O_APPEND|O_RDWR|O_CREAT|O_NOATIME|O_DSYNC"
  "O_APPEND|O_RDWR|O_CREAT|O_DSYNC")
# 2. The background thread re-polls the staging buffers every 1us when idle,
#    which keeps a core busy in every process. 100us still drains a 1 MiB
#    per-thread buffer long before any realistic producer fills it, and a
#    producer never waits on this thread.
_axon_nanolog_patch(Config.h
  "POLL_INTERVAL_NO_WORK_US = 1;"
  "POLL_INTERVAL_NO_WORK_US = 100;")
# 3. Uses std::array without including <array>; newer libstdc++ stopped
#    pulling it in transitively.
_axon_nanolog_patch(NanoLogCpp17.h
  "#include <algorithm>"
  "#include <algorithm>\n#include <array>")

# The runtime is 2020 code: compile it with its own flags, not the services'
# -Werror set.
add_library(nanolog STATIC
  ${_nl_rt}/Cycles.cc
  ${_nl_rt}/Util.cc
  ${_nl_rt}/Log.cc
  ${_nl_rt}/NanoLog.cc
  ${_nl_rt}/RuntimeLogger.cc
  ${_nl_rt}/TimeTrace.cc
  ${CMAKE_CURRENT_SOURCE_DIR}/src/nanolog_stub.cpp
)
set_target_properties(nanolog PROPERTIES
  CXX_STANDARD 17
  CXX_STANDARD_REQUIRED ON
  POSITION_INDEPENDENT_CODE ON)
target_compile_options(nanolog PRIVATE -w -O3)
target_compile_definitions(nanolog PRIVATE NDEBUG)
# SYSTEM: the header is expanded inside our -Werror code.
target_include_directories(nanolog SYSTEM PUBLIC ${_nl_rt})
find_package(Threads REQUIRED)
target_link_libraries(nanolog PUBLIC Threads::Threads rt)

add_executable(nanolog_decompressor
  ${_nl_rt}/LogDecompressor.cc
  ${_nl_rt}/Cycles.cc
  ${_nl_rt}/Util.cc
  ${_nl_rt}/Log.cc
  ${CMAKE_CURRENT_SOURCE_DIR}/src/nanolog_stub.cpp
)
set_target_properties(nanolog_decompressor PROPERTIES CXX_STANDARD 17 CXX_STANDARD_REQUIRED ON)
target_compile_options(nanolog_decompressor PRIVATE -w -O2)
target_include_directories(nanolog_decompressor PRIVATE ${_nl_rt})
target_link_libraries(nanolog_decompressor PRIVATE Threads::Threads rt)

add_library(axon_log STATIC src/log.cpp)
add_library(axon::log ALIAS axon_log)
target_compile_features(axon_log PUBLIC cxx_std_20)
target_include_directories(axon_log PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_link_libraries(axon_log PUBLIC nanolog)
# A format/argument mismatch would otherwise surface only at decompression,
# as garbage. Every user of the macros gets the check.
target_compile_options(axon_log PUBLIC -Werror=format)
# Tests decompress what they wrote to check it.
set(AXON_NANOLOG_DECOMPRESSOR $<TARGET_FILE:nanolog_decompressor> CACHE INTERNAL "")
