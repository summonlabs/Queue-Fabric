// Queue Fabric - vendor-neutral queue lifecycle and occupancy governance runtime.
// Copyright 2026 Summon Software Labs.
// SPDX-License-Identifier: Apache-2.0
#include "qf/policy.hpp"

#include <algorithm>

namespace qf {

const ClassPolicy* FabricPolicy::find_class(ClassId cls) const noexcept {
  for (const auto& entry : classes) {
    if (entry.cls == cls) {
      return &entry;
    }
  }
  return nullptr;
}

namespace {

std::uint64_t first_configured(std::uint64_t queue, std::uint64_t cls, std::uint64_t fallback) noexcept {
  if (queue != 0) {
    return queue;
  }
  return cls != 0 ? cls : fallback;
}

/// A limit of zero is not configured and bounds nothing.
std::uint64_t bounded_by(std::uint64_t value, std::uint64_t limit) noexcept {
  return limit != 0 ? std::min(value, limit) : value;
}

/// Freshness window of the most specific level that sets one, bounded by the
/// hard limit. A window that is zero or negative is not set.
Nanos configured_window(const FabricPolicy& policy, const Thresholds& thresholds, const ClassPolicy* cls) noexcept {
  const Nanos candidates[] = {thresholds.occupancy_stale_after,
                              cls != nullptr ? cls->occupancy_stale_after : Nanos{0},
                              cls != nullptr ? cls->thresholds.occupancy_stale_after : Nanos{0},
                              policy.default_thresholds.occupancy_stale_after,
                              policy.occupancy_stale_after};
  for (const Nanos window : candidates) {
    if (window > 0) {
      return std::min<Nanos>(window, limits::kMaxFreshnessWindowNanos);
    }
  }
  return 0;
}

}  // namespace

Thresholds FabricPolicy::resolve(const Thresholds& queue_thresholds, ClassId cls) const noexcept {
  const ClassPolicy* class_policy = find_class(cls);
  const Thresholds class_thresholds = class_policy != nullptr ? class_policy->thresholds : Thresholds{};
  Thresholds resolved{};
  resolved.max_occupancy_bytes = first_configured(
      queue_thresholds.max_occupancy_bytes, class_thresholds.max_occupancy_bytes, default_thresholds.max_occupancy_bytes);
  // Each field falls back on its own, so a watermark taken from the policy may
  // lie above a limit the queue sets itself. The nearer limit wins.
  resolved.high_watermark_bytes =
      bounded_by(first_configured(queue_thresholds.high_watermark_bytes, class_thresholds.high_watermark_bytes,
                                  default_thresholds.high_watermark_bytes),
                 resolved.max_occupancy_bytes);
  resolved.low_watermark_bytes =
      bounded_by(bounded_by(first_configured(queue_thresholds.low_watermark_bytes, class_thresholds.low_watermark_bytes,
                                             default_thresholds.low_watermark_bytes),
                            resolved.max_occupancy_bytes),
                 resolved.high_watermark_bytes);
  resolved.max_packets =
      first_configured(queue_thresholds.max_packets, class_thresholds.max_packets, default_thresholds.max_packets);
  resolved.occupancy_stale_after = configured_window(*this, queue_thresholds, class_policy);
  return resolved;
}

Nanos FabricPolicy::stale_after_for(const Thresholds& effective, ClassId cls) const noexcept {
  return configured_window(*this, effective, find_class(cls));
}

}  // namespace qf
