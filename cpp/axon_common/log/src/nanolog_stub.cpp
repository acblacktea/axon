// NanoLog's runtime still references one symbol from the preprocessor build's
// generated code in a diagnostic path (Log.cc). In C++17 mode there is no
// generated code, so it is defined here with no static log sites.
#include <cstddef>

namespace GeneratedFunctions {
std::size_t numLogIds = 0;
}  // namespace GeneratedFunctions
