#pragma once

#include <charconv>
#include <cstdint>
#include <stdexcept>
#include <string>
#include <string_view>

#include "axon/core/decimal.h"

namespace axon::market_data {

// Exchanges send prices, sizes and often timestamps as JSON strings.
// std::from_chars parses the view in place: no std::string allocation and no
// locale lookup, about 4x faster than std::stod(std::string(...)). The result
// is the same correctly-rounded double. Bad input throws, as std::stod did; the
// WebSocket read loop catches per message.
inline double parse_double(std::string_view s) {
    double v = 0.0;
    const auto [end, ec] = std::from_chars(s.data(), s.data() + s.size(), v);
    if (ec != std::errc{} || end == s.data())
        throw std::invalid_argument("not a number: \"" + std::string(s) + '"');
    return v;
}

// Exchange decimal text -> fixed-point, exactly. Out of range (|v| > 9.22e9)
// or malformed throws: a clamped price would be worse than a dropped message.
inline axon::core::Price parse_price(std::string_view s) {
    const auto d = axon::core::Price::from_string(s);
    if (!d) throw std::invalid_argument("not a decimal in range: \"" + std::string(s) + '"');
    return *d;
}

inline std::int64_t parse_int64(std::string_view s) {
    std::int64_t v = 0;
    const auto [end, ec] = std::from_chars(s.data(), s.data() + s.size(), v);
    if (ec != std::errc{} || end == s.data())
        throw std::invalid_argument("not an integer: \"" + std::string(s) + '"');
    return v;
}

} // namespace axon::market_data
