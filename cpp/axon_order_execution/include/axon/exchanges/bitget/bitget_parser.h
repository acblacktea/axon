// Bitget UTA (API v3): private push parser.
//
// Pushes look like {"action":"snapshot","arg":{"instType":"UTA","topic":T},
// "data":[...],"ts":N}. Login/subscribe acknowledgements and order-entry
// replies carry "event" instead, and are claimed by the session before they
// reach this parser (see bitget_oms.cpp) -- this one only reads data.
//
// Shapes verified against the demo service, 2026-12-13:
//
//   * ORDER PUSHES ARE FULL STATE. Every "order" push is the order's whole
//     current state ("action" is always "snapshot"). There is no sequence
//     number: updatedTime orders them.
//
//   * STATUS SPELLINGS. "new" (and "live", which the REST side uses) is
//     working; "cancelled" has two Ls. The best-practices guide writes
//     "canceled", so both are accepted.
//
//   * ABSENT IS "" OR "0". price is "" on a market order; avgPrice is "0"
//     until something fills. Neither is a real price of zero.
//
//   * FILLS come on their own "fill" topic: execId, execQty, execPrice,
//     tradeScope maker/taker, and fees ONLY as a feeDetail list. A fee
//     charged is positive.
//
//   * holdSide, not posSide, names the position side on order and fill
//     pushes. Irrelevant in one-way mode, which is the only one supported.

#pragma once

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string_view>

#include "axon/core/timestamp.h"
#include "axon/models/portfolio.h"
#include "axon/transport/hot_messages.h"
#include "axon/exchanges/bitget/bitget_builder.h"
#include "axon/exchanges/common/exchange_events.h"
#include "axon/exchanges/common/json_view.h"

namespace axon::exchanges::bitget {

using MessageKind = ExchangeMessageKind;
using ParseResult = ExchangeParseResult;

struct StatusMapping {
  models::OrderStatus status;
  bool recognised;
};

constexpr StatusMapping map_order_status(std::string_view s) noexcept {
  if (s == "new" || s == "live") {
    return {models::OrderStatus::kOpen, true};
  }
  if (s == "partially_filled") {
    return {models::OrderStatus::kPartiallyFilled, true};
  }
  if (s == "filled") {
    return {models::OrderStatus::kFilled, true};
  }
  if (s == "cancelled" || s == "canceled") {
    return {models::OrderStatus::kCancelled, true};
  }
  return {models::OrderStatus::kOpen, false};
}

constexpr models::OrderType map_order_type(std::string_view s) noexcept {
  return s == "market" ? models::OrderType::kMarket : models::OrderType::kLimit;
}

// A price field that is set: present, non-empty, and not zero.
inline std::optional<core::Price> set_price(Value v) noexcept {
  auto p = v.as_decimal();
  if (p.has_value() && p->raw() == 0) {
    return std::nullopt;
  }
  return p;
}

class BitgetParser {
 public:
  explicit BitgetParser(std::size_t max_message_bytes = 64u * 1024u)
      : doc_(max_message_bytes) {}

  template <typename Handler>
  ParseResult parse(const char* data, std::size_t len, std::size_t capacity,
                    Handler& handler) {
    ParseResult result;
    const std::string_view text(data, len);
    if (text == "pong" || text == "ping") {
      result.kind = MessageKind::kHeartbeat;
      return result;
    }

    auto root_opt = doc_.parse(data, len, capacity);
    if (!root_opt.has_value()) {
      result.kind = MessageKind::kParseError;
      result.error = "malformed JSON";
      return result;
    }
    Object root = *root_opt;

    auto arg = root["arg"].as_object();
    if (!arg.has_value()) {
      result.kind = MessageKind::kUnknown;
      return result;
    }
    const auto topic = (*arg)["topic"].as_string();
    if (!topic.has_value()) {
      result.kind = MessageKind::kUnknown;
      return result;
    }
    result.channel = *topic;

    auto arr = root["data"].as_array();
    if (!arr.has_value()) {
      result.kind = MessageKind::kParseError;
      result.error = "push data is not an array";
      return result;
    }

    if (*topic == kOrderTopic) {
      result.kind = MessageKind::kOrderUpdate;
      bool unknown = false;
      result.emitted = arr->for_each_object([&](Object& d) {
        transport::OrderUpdateMsg msg{};
        bool unknown_state = false;
        if (parse_order(d, next_seq(), msg, unknown_state)) {
          unknown = unknown || unknown_state;
          handler.on_order(msg);
        }
      });
      result.unknown_order_state = unknown;
      return result;
    }

    if (*topic == kFillTopic) {
      result.kind = MessageKind::kTradeUpdate;
      result.emitted = arr->for_each_object([&](Object& d) {
        transport::FillMsg msg{};
        if (parse_fill(d, next_seq(), msg)) {
          handler.on_fill(msg);
        }
      });
      return result;
    }

    if (*topic == kAccountTopic) {
      result.kind = MessageKind::kPortfolioUpdate;
      result.emitted = arr->for_each_object([&](Object& d) {
        models::AccountSummary account;
        parse_account(d, account);
        handler.on_account(account);
      });
      return result;
    }

    // "position" and anything newer: known to exist, nothing to do with it.
    result.kind = MessageKind::kUnknown;
    return result;
  }

  std::uint64_t sequence() const noexcept { return seq_; }

 private:
  std::uint64_t next_seq() noexcept { return ++seq_; }

  static bool parse_order(Object& d, std::uint64_t seq, transport::OrderUpdateMsg& out,
                          bool& unknown_state) noexcept {
    out.hdr.init(transport::HotMsgType::kOrderUpdate, sizeof(transport::OrderUpdateMsg),
                 seq);
    if (!out.exchange.assign(kExchangeName)) {
      return false;
    }
    const auto symbol = d["symbol"].as_string();
    const auto order_id = d["orderId"].as_string();
    const auto side = d["side"].as_string();
    if (!symbol.has_value() || !order_id.has_value() || !side.has_value() ||
        order_id->empty()) {
      return false;
    }
    if (!out.order_id.assign(*order_id) || !out.instrument.assign(*symbol)) {
      return false;
    }
    out.side = static_cast<std::uint8_t>(*side == "buy" ? models::OrderSide::kBuy
                                                        : models::OrderSide::kSell);
    out.order_type =
        static_cast<std::uint8_t>(map_order_type(d["orderType"].as_string().value_or("limit")));

    const auto qty = d["qty"].as_decimal();
    out.amount_raw = qty.has_value() ? qty->raw() : 0;

    const auto px = set_price(d["price"]);
    out.has_price = px.has_value() ? 1 : 0;
    out.price_raw = px.has_value() ? px->raw() : 0;

    const auto filled = d["cumExecQty"].as_decimal();
    out.filled_amount_raw = filled.has_value() ? filled->raw() : 0;

    const auto avg = set_price(d["avgPrice"]);
    out.has_average_price = avg.has_value() ? 1 : 0;
    out.average_price_raw = avg.has_value() ? avg->raw() : 0;

    const auto status = d["orderStatus"].as_string();
    const StatusMapping mapping = status.has_value()
                                      ? map_order_status(*status)
                                      : StatusMapping{models::OrderStatus::kOpen, true};
    unknown_state = !mapping.recognised;
    out.status = static_cast<std::uint8_t>(mapping.status);
    out.liquidity = static_cast<std::uint8_t>(models::Liquidity::kMaker);

    const auto created = d["createdTime"].as_int();
    const auto updated = d["updatedTime"].as_int();
    const std::int64_t ms = updated.value_or(created.value_or(0));
    out.exchange_ts_ns = ms != 0 ? core::Timestamp::from_millis(ms).ns() : 0;

    // The client order id we sent ties this update to its request.
    out.internal_order_id.clear();
    if (const auto cid = d["clientOid"].as_string(); cid.has_value()) {
      static_cast<void>(out.internal_order_id.assign(*cid));
    }
    out.strategy_id.clear();
    std::memset(out.reserved, 0, sizeof(out.reserved));
    return true;
  }

  static bool parse_fill(Object& d, std::uint64_t seq, transport::FillMsg& out) noexcept {
    out.hdr.init(transport::HotMsgType::kFill, sizeof(transport::FillMsg), seq);
    if (!out.exchange.assign(kExchangeName)) {
      return false;
    }
    const auto symbol = d["symbol"].as_string();
    const auto order_id = d["orderId"].as_string();
    const auto exec_id = d["execId"].as_string();
    const auto side = d["side"].as_string();
    if (!symbol.has_value() || !order_id.has_value() || !exec_id.has_value() ||
        !side.has_value() || exec_id->empty()) {
      return false;
    }
    if (!out.trade_id.assign(*exec_id) || !out.order_id.assign(*order_id) ||
        !out.instrument.assign(*symbol)) {
      return false;
    }
    out.side = static_cast<std::uint8_t>(*side == "buy" ? models::OrderSide::kBuy
                                                        : models::OrderSide::kSell);
    const auto qty = d["execQty"].as_decimal();
    out.amount_raw = qty.has_value() ? qty->raw() : 0;
    if (out.amount_raw == 0) {
      return false;
    }
    const auto px = d["execPrice"].as_decimal();
    out.price_raw = px.has_value() ? px->raw() : 0;

    // The fee is only given as a list; a perp fill has one entry.
    std::int64_t fee = 0;
    std::string_view fee_coin = "USDT";
    if (auto details = d["feeDetail"].as_array(); details.has_value()) {
      bool first = true;
      details->for_each_object([&](Object& f) {
        if (!first) return;
        first = false;
        if (const auto v = f["fee"].as_decimal(); v.has_value()) fee = v->raw();
        if (const auto c = f["feeCoin"].as_string(); c.has_value() && !c->empty())
          fee_coin = *c;
      });
    }
    out.fee_raw = fee;
    if (!out.fee_currency.assign(fee_coin)) {
      return false;
    }

    out.liquidity = static_cast<std::uint8_t>(
        d["tradeScope"].as_string().value_or("taker") == "maker" ? models::Liquidity::kMaker
                                                                 : models::Liquidity::kTaker);
    auto ts = d["execTime"].as_int();
    if (!ts.has_value()) {
      ts = d["updatedTime"].as_int();
    }
    out.exchange_ts_ns = ts.has_value() && *ts != 0 ? core::Timestamp::from_millis(*ts).ns() : 0;

    out.strategy_id.clear();
    std::memset(out.reserved, 0, sizeof(out.reserved));
    return true;
  }

  // The unified account: totals in USD, a per-coin breakdown not carried here.
  static void parse_account(Object& d, models::AccountSummary& out) {
    out.exchange = std::string(kExchangeName);
    out.currency = "USD";
    out.equity = d["totalEquity"].as_decimal().value_or(core::Price{});
    out.available_funds = d["effEquity"].as_decimal().value_or(core::Price{});
    out.initial_margin = d["imr"].as_decimal().value_or(core::Price{});
    out.maintenance_margin = d["mmr"].as_decimal().value_or(core::Price{});
    out.balance = out.equity;
    out.margin_balance = out.equity;
    out.timestamp = core::Timestamp{};
  }

  Document doc_;
  std::uint64_t seq_ = 0;
};

}  // namespace axon::exchanges::bitget
