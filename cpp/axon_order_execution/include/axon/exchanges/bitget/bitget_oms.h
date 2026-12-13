// Bitget order management: the private feed session (which also carries
// order entry) and the REST snapshots. Counterpart of bitget_ems.h.
#pragma once

#include "axon/oms/oms_exchange.h"

namespace axon::exchanges::bitget {

const oms::OmsExchange& oms_exchange();

}  // namespace axon::exchanges::bitget
