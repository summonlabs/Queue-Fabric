// Queue Fabric - vendor-neutral queue lifecycle and occupancy governance runtime.
// Copyright 2026 Summon Software Labs.
// SPDX-License-Identifier: Apache-2.0
#include "qf/occupancy.hpp"

#include <limits>

namespace qf {

const char* to_string(Freshness value) noexcept {
  switch (value) {
    case Freshness::unknown: return "unknown";
    case Freshness::fresh: return "fresh";
    case Freshness::stale_age: return "stale_age";
    case Freshness::stale_restart: return "stale_restart";
    case Freshness::stale_generation: return "stale_generation";
    case Freshness::stale_epoch: return "stale_epoch";
    case Freshness::future_timestamp: return "future_timestamp";
    case Freshness::stale_backend: return "stale_backend";
  }
  return "unknown";
}

Nanos occupancy_age(Nanos now, Nanos observed_at) noexcept {
  if (observed_at >= now) {
    return 0;
  }
  constexpr Nanos kOldest = std::numeric_limits<Nanos>::max();
  if (observed_at < 0 && now > kOldest + observed_at) {
    return kOldest;
  }
  return now - observed_at;
}

Nanos effective_freshness_window(const OccupancyPolicy& policy) noexcept {
  if (policy.max_age <= 0 || policy.max_age > limits::kMaxFreshnessWindowNanos) {
    return limits::kMaxFreshnessWindowNanos;
  }
  return policy.max_age;
}

bool observation_ahead_of_clock(Nanos now, Nanos observed_at, const OccupancyPolicy& policy) noexcept {
  if (observed_at <= now) {
    return false;
  }
  if (policy.max_future_skew <= 0) {
    return true;
  }
  if (now > std::numeric_limits<Nanos>::max() - policy.max_future_skew) {
    return false;
  }
  return observed_at > now + policy.max_future_skew;
}

namespace {

// Invalidations that record why evidence stopped being authoritative are
// sticky: only new evidence clears them. That includes a lost class binding,
// which leaves the queue generation of the observation unchanged.
bool is_sticky(Freshness reason) noexcept {
  return reason == Freshness::stale_restart || reason == Freshness::stale_epoch ||
         reason == Freshness::stale_backend || reason == Freshness::stale_generation;
}

}  // namespace

Freshness classify_freshness(const OccupancyState& state,
                             Nanos now,
                             const OccupancyPolicy& policy,
                             Generation current_generation) noexcept {
  if (!state.present) {
    return Freshness::unknown;
  }
  if (is_sticky(state.freshness)) {
    return state.freshness;
  }
  if (policy.require_generation_match && state.queue_generation != current_generation) {
    return Freshness::stale_generation;
  }
  if (observation_ahead_of_clock(now, state.observed_at, policy)) {
    return Freshness::future_timestamp;
  }
  if (occupancy_age(now, state.observed_at) > effective_freshness_window(policy)) {
    return Freshness::stale_age;
  }
  return Freshness::fresh;
}

bool occupancy_authoritative(const OccupancyState& state) noexcept { return state.present && state.freshness == Freshness::fresh; }

void invalidate_occupancy(OccupancyState& state, Freshness reason) noexcept {
  if (!state.present) {
    state.freshness = Freshness::unknown;
    return;
  }
  state.freshness = reason;
}

}  // namespace qf
