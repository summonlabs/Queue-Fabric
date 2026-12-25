// Queue Fabric - vendor-neutral queue lifecycle and occupancy governance runtime.
// Copyright 2026 Summon Software Labs.
// SPDX-License-Identifier: Apache-2.0
//
// Documented promises of the decision rules: stale evidence, thresholds,
// policy fallback, drain evidence, attempt identities, explanation, self-audit,
// evidence invalidation and the benchmark harness.
#include <cstdint>
#include <limits>
#include <string>
#include <vector>

#include "qf/fabric.hpp"
#include "qf/process.hpp"
#include "support/fixture.hpp"
#include "support/test_framework.hpp"

using namespace qf;
using qftest::Fixture;

namespace {

constexpr Nanos kSecond = limits::kNanosPerSecond;
constexpr std::uint64_t kBackendLife = 3;

BackendId register_backend(Fixture& fixture) {
  auto registered = fixture.fabric->register_backend(fixture.resource, Incarnation::from_value(kBackendLife), fixture.owner,
                                                     fixture.fabric->epoch(), fixture.provenance());
  QF_REQUIRE(registered.ok());
  return registered.value();
}

BackendApplied acknowledgement(Fixture& fixture, QueueId queue, BackendId backend) {
  BackendApplied applied{};
  applied.known = true;
  applied.backend = backend;
  applied.backend_incarnation = Incarnation::from_value(kBackendLife);
  applied.epoch = fixture.fabric->epoch();
  applied.applied_class = ClassBinding{fixture.class_id, fixture.class_generation};
  applied.queue_generation = fixture.generation_of(queue);
  applied.applied_max_occupancy_bytes = 8192;
  return applied;
}

DrainEvidence drained_report(Fixture& fixture, BackendId backend) {
  DrainEvidence evidence{};
  evidence.records = 1;
  evidence.backend.request_accepted = true;
  evidence.backend.reported_drained = true;
  evidence.backend.backend = backend;
  evidence.backend.backend_incarnation = Incarnation::from_value(kBackendLife);
  evidence.backend.epoch = fixture.fabric->epoch();
  evidence.backend.observed_at = fixture.clock.now_nanos();
  evidence.occupancy_zero_observed = true;
  evidence.zero_observed_at = fixture.clock.now_nanos();
  return evidence;
}

/// Acknowledges, drains and quiesces an active queue.
BackendId walk_to_quiescence(Fixture& fixture, QueueId queue) {
  const BackendId backend = register_backend(fixture);
  const Generation generation = fixture.generation_of(queue);
  QF_REQUIRE(fixture.fabric
                 ->acknowledge_backend(fixture.context(), queue, generation, acknowledgement(fixture, queue, backend))
                 .ok());
  QF_REQUIRE(fixture.fabric->request_drain(fixture.context(), queue, generation).ok());
  QF_REQUIRE(fixture.fabric->ingest_occupancy(fixture.context(), fixture.sample(queue, 0, 0)).ok());
  QF_REQUIRE(
      fixture.fabric->submit_drain_evidence(fixture.context(), queue, generation, drained_report(fixture, backend)).ok());
  QF_REQUIRE(fixture.fabric->quiesce_queue(fixture.context(), queue, generation).ok());
  return backend;
}

Explanation explained(Fixture& fixture, QueueId queue) {
  auto explanation = fixture.fabric->explain(queue);
  QF_REQUIRE(explanation.ok());
  return explanation.value();
}

void declare_class_again(Fixture& fixture) {
  QF_REQUIRE(fixture.fabric
                 ->declare_class(fixture.resource, "gold", 9, QosRef{}, fixture.owner, fixture.fabric->epoch(),
                                 fixture.provenance())
                 .ok());
}

std::string violations_of(Fixture& fixture) {
  std::vector<std::string> violations;
  fixture.fabric->validate_invariants(violations);
  std::string out;
  for (const auto& violation : violations) {
    out += violation + "\n";
  }
  return out;
}

std::size_t line_count(const std::string& text) {
  std::size_t lines = 1;
  for (const char character : text) {
    lines += character == '\n' ? 1u : 0u;
  }
  return lines;
}

}  // namespace

// ---- stale evidence ---------------------------------------------------------

QF_TEST(contract_governance, declaring_a_class_again_does_not_revive_stale_evidence) {
  Fixture fixture{};
  const QueueId queue = fixture.activate_queue("q0");
  QF_REQUIRE(fixture.fabric->ingest_occupancy(fixture.context(), fixture.sample(queue, 64)).ok());
  QF_REQUIRE(fixture.fabric->advance_epoch(fixture.owner, fixture.provenance()).ok());
  QF_REQUIRE(!explained(fixture, queue).threshold_eval.admission_authorized);

  declare_class_again(fixture);
  const Explanation after = explained(fixture, queue);
  QF_CHECK(after.occupancy.freshness != Freshness::fresh);
  QF_CHECK(after.threshold_eval.band == ThresholdBand::unknown);
  QF_CHECK(!after.threshold_eval.admission_authorized);
}

QF_TEST(contract_governance, superseded_class_binding_authorizes_no_admission) {
  Fixture fixture{};
  const QueueId queue = fixture.activate_queue("q0");
  declare_class_again(fixture);
  // Whether the observation is taken or refused, the old binding stays unusable.
  (void)fixture.fabric->ingest_occupancy(fixture.context(), fixture.sample(queue, 64));
  const Explanation after = explained(fixture, queue);
  QF_CHECK(after.threshold_eval.band == ThresholdBand::unknown);
  QF_CHECK(!after.threshold_eval.admission_authorized);
  QF_CHECK(!after.stale_reason.empty());
}

QF_TEST(contract_governance, observation_from_the_distant_past_is_not_fresh) {
  Fixture fixture{};
  fixture.clock.advance(5 * kSecond);
  const QueueId queue = fixture.activate_queue("q0");
  OccupancySample ancient = fixture.sample(queue, 64);
  ancient.observed_at = std::numeric_limits<Nanos>::min();
  (void)fixture.fabric->ingest_occupancy(fixture.context(), ancient);
  const Explanation after = explained(fixture, queue);
  QF_CHECK(!after.threshold_eval.admission_authorized);
  QF_CHECK(after.occupancy.freshness != Freshness::fresh);
  QF_CHECK_EQ(occupancy_age(kSecond, std::numeric_limits<Nanos>::min()), std::numeric_limits<Nanos>::max());
}

QF_TEST(contract_governance, freshness_window_never_exceeds_the_hard_limit) {
  for (const Nanos configured : {Nanos{0}, 30 * limits::kMaxFreshnessWindowNanos}) {
    FabricConfig config{};
    config.policy.occupancy_stale_after = configured;
    config.occupancy.max_age = configured;
    Fixture fixture{config};
    const QueueId queue = fixture.activate_queue("q0");
    QF_REQUIRE(fixture.fabric->ingest_occupancy(fixture.context(), fixture.sample(queue, 64)).ok());
    fixture.clock.advance(limits::kMaxFreshnessWindowNanos);
    QF_CHECK(explained(fixture, queue).threshold_eval.admission_authorized);
    fixture.clock.advance(1);
    const Explanation after = explained(fixture, queue);
    QF_CHECK(after.occupancy.freshness == Freshness::stale_age);
    QF_CHECK(!after.threshold_eval.admission_authorized);
  }
}

// ---- thresholds and policy --------------------------------------------------

QF_TEST(contract_governance, class_policy_without_a_field_falls_back_to_the_defaults) {
  FabricPolicy policy{};
  policy.default_thresholds.low_watermark_bytes = 1024;
  policy.default_thresholds.high_watermark_bytes = 4096;
  policy.default_thresholds.max_occupancy_bytes = 8192;
  policy.default_thresholds.max_packets = 64;
  ClassPolicy only_window{};
  only_window.cls = ClassId::from_value(1);
  only_window.occupancy_stale_after = 5 * kSecond;
  policy.classes.push_back(only_window);

  const Thresholds resolved = policy.resolve(Thresholds{}, only_window.cls);
  QF_CHECK_EQ(resolved.low_watermark_bytes, 1024ull);
  QF_CHECK_EQ(resolved.high_watermark_bytes, 4096ull);
  QF_CHECK_EQ(resolved.max_occupancy_bytes, 8192ull);
  QF_CHECK_EQ(resolved.max_packets, 64ull);
  QF_CHECK_EQ(resolved.occupancy_stale_after, 5 * kSecond);
}

QF_TEST(contract_governance, freshness_window_in_policy_thresholds_is_honoured) {
  FabricPolicy policy{};
  policy.default_thresholds.occupancy_stale_after = kSecond / 4;
  ClassPolicy strict{};
  strict.cls = ClassId::from_value(7);
  strict.thresholds.occupancy_stale_after = kSecond / 8;
  policy.classes.push_back(strict);
  QF_CHECK_EQ(policy.resolve(Thresholds{}, ClassId::from_value(1)).occupancy_stale_after, kSecond / 4);
  QF_CHECK_EQ(policy.resolve(Thresholds{}, strict.cls).occupancy_stale_after, kSecond / 8);
  QF_CHECK_EQ(policy.stale_after_for(Thresholds{}, strict.cls), kSecond / 8);
}

QF_TEST(contract_governance, policy_watermarks_stay_below_the_maximum_of_the_queue) {
  FabricConfig config{};
  config.policy.default_thresholds = Thresholds{1024, 4096, 8192, 0, 0};
  Fixture fixture{config};
  const QueueId queue = fixture.declare_queue("q0", 0, 0, 100, 0);
  QF_REQUIRE(fixture.fabric->validate_queue(fixture.context(), queue, fixture.generation_of(queue)).ok());
  QF_REQUIRE(fixture.fabric->activate_queue(fixture.context(), queue, fixture.generation_of(queue)).ok());
  QF_CHECK(explained(fixture, queue).thresholds.consistent());
  // The same ladder is handed to a backend.
  auto plan = fixture.fabric->plan_backend_apply(queue, fixture.generation_of(queue), fixture.owner, fixture.provenance());
  QF_REQUIRE(plan.ok());
  QF_CHECK_EQ(plan.value().thresholds.max_occupancy_bytes, 100ull);
  QF_CHECK(plan.value().thresholds.consistent());
}

QF_TEST(contract_governance, queue_at_its_packet_maximum_admits_nothing) {
  const Thresholds thresholds{100, 500, 1000, 50, 0};
  QF_CHECK(evaluate_thresholds(thresholds, 10, 49, true).admission_authorized);
  const ThresholdEvaluation full = evaluate_thresholds(thresholds, 10, 50, true);
  QF_CHECK(full.band == ThresholdBand::at_limit);
  QF_CHECK(!full.admission_authorized);
}

QF_TEST(contract_governance, missing_evidence_leaves_no_headroom) {
  Fixture fixture{};
  const QueueId queue = fixture.activate_queue("q0");
  const Explanation without_evidence = explained(fixture, queue);
  QF_CHECK(!without_evidence.threshold_eval.admission_authorized);
  QF_CHECK_EQ(without_evidence.threshold_eval.headroom_bytes, 0ull);
}

QF_TEST(contract_governance, empty_queue_is_not_above_a_watermark_nobody_set) {
  const Thresholds only_maximum{0, 0, 1000, 0, 0};
  QF_CHECK(evaluate_thresholds(only_maximum, 0, 0, true).band != ThresholdBand::above_high);
}

QF_TEST(contract_governance, unset_maximum_admits_nothing_and_is_not_reported_as_exceeded) {
  Fixture fixture{};
  const QueueId queue = fixture.declare_queue("q0", 0, 0, 0, 0);
  QF_REQUIRE(fixture.fabric->validate_queue(fixture.context(), queue, fixture.generation_of(queue)).ok());
  QF_REQUIRE(fixture.fabric->activate_queue(fixture.context(), queue, fixture.generation_of(queue)).ok());
  QF_REQUIRE(fixture.fabric->ingest_occupancy(fixture.context(), fixture.sample(queue, 100)).ok());
  const Explanation after = explained(fixture, queue);
  QF_CHECK(!after.threshold_eval.admission_authorized);
  QF_CHECK((after.threshold_eval.band == ThresholdBand::exceeded) == (after.overflow_events != 0));
}

// ---- drain evidence ---------------------------------------------------------

QF_TEST(contract_governance, drained_report_of_an_earlier_attempt_does_not_quiesce) {
  Fixture fixture{};
  fixture.clock.advance(kSecond);
  const QueueId queue = fixture.activate_queue("q0");
  const Generation generation = fixture.generation_of(queue);
  const BackendId backend = register_backend(fixture);
  QF_REQUIRE(fixture.fabric
                 ->acknowledge_backend(fixture.context(), queue, generation, acknowledgement(fixture, queue, backend))
                 .ok());
  QF_REQUIRE(fixture.fabric->request_drain(fixture.context(), queue, generation).ok());
  const DrainEvidence earlier = drained_report(fixture, backend);
  QF_REQUIRE(fixture.fabric->cancel_drain(fixture.context(), queue, generation).ok());

  fixture.clock.advance(kSecond);
  QF_REQUIRE(fixture.fabric->request_drain(fixture.context(), queue, generation).ok());
  (void)fixture.fabric->submit_drain_evidence(fixture.context(), queue, generation, earlier);
  QF_REQUIRE(fixture.fabric->ingest_occupancy(fixture.context(), fixture.sample(queue, 0, 0)).ok());
  QF_CHECK_CODE(fixture.fabric->quiesce_queue(fixture.context(), queue, generation), Code::drain_incomplete);

  QF_REQUIRE(
      fixture.fabric->submit_drain_evidence(fixture.context(), queue, generation, drained_report(fixture, backend)).ok());
  QF_CHECK(fixture.fabric->quiesce_queue(fixture.context(), queue, generation).ok());
}

QF_TEST(contract_governance, zero_observation_from_the_future_does_not_quiesce) {
  FabricConfig config{};
  config.occupancy.max_future_skew = 0;
  Fixture fixture{config};
  const QueueId queue = fixture.activate_queue("q0");
  const Generation generation = fixture.generation_of(queue);
  const BackendId backend = register_backend(fixture);
  QF_REQUIRE(fixture.fabric
                 ->acknowledge_backend(fixture.context(), queue, generation, acknowledgement(fixture, queue, backend))
                 .ok());
  QF_REQUIRE(fixture.fabric->request_drain(fixture.context(), queue, generation).ok());
  OccupancySample future = fixture.sample(queue, 0, 0);
  future.observed_at = fixture.clock.now_nanos() + 3600 * kSecond;
  (void)fixture.fabric->ingest_occupancy(fixture.context(), future);
  QF_REQUIRE(
      fixture.fabric->submit_drain_evidence(fixture.context(), queue, generation, drained_report(fixture, backend)).ok());
  QF_CHECK(!fixture.fabric->quiesce_queue(fixture.context(), queue, generation).ok());
}

QF_TEST(contract_governance, drain_evidence_of_a_lost_publisher_is_collected_again) {
  Fixture fixture{};
  const QueueId queue = fixture.activate_queue("q0");
  const Generation generation = fixture.generation_of(queue);
  const BackendId backend = register_backend(fixture);
  QF_REQUIRE(fixture.fabric
                 ->acknowledge_backend(fixture.context(), queue, generation, acknowledgement(fixture, queue, backend))
                 .ok());
  QF_REQUIRE(fixture.fabric->request_drain(fixture.context(), queue, generation).ok());
  QF_REQUIRE(
      fixture.fabric->submit_drain_evidence(fixture.context(), queue, generation, drained_report(fixture, backend)).ok());
  QF_REQUIRE(
      fixture.fabric->invalidate_evidence(queue, fixture.owner, fixture.fabric->epoch(), "publisher lost").ok());
  QF_REQUIRE(fixture.fabric->ingest_occupancy(fixture.context(), fixture.sample(queue, 0, 0)).ok());
  QF_CHECK(!fixture.fabric->quiesce_queue(fixture.context(), queue, generation).ok());

  QF_REQUIRE(
      fixture.fabric->submit_drain_evidence(fixture.context(), queue, generation, drained_report(fixture, backend)).ok());
  QF_CHECK(fixture.fabric->quiesce_queue(fixture.context(), queue, generation).ok());
}

QF_TEST(contract_governance, epoch_advance_marks_a_queue_with_only_drain_evidence_stale) {
  Fixture fixture{};
  const QueueId queue = fixture.activate_queue("q0");
  const Generation generation = fixture.generation_of(queue);
  const BackendId backend = register_backend(fixture);
  QF_REQUIRE(fixture.fabric->request_drain(fixture.context(), queue, generation).ok());
  QF_REQUIRE(
      fixture.fabric->submit_drain_evidence(fixture.context(), queue, generation, drained_report(fixture, backend)).ok());
  QF_REQUIRE(fixture.fabric->advance_epoch(fixture.owner, fixture.provenance()).ok());
  const auto record = fixture.fabric->queue_record(queue);
  QF_REQUIRE(record.ok());
  QF_CHECK(record.value().stale());
}

QF_TEST(contract_governance, evidence_is_not_changed_after_shutdown) {
  Fixture fixture{};
  const QueueId queue = fixture.activate_queue("q0");
  QF_REQUIRE(fixture.fabric->ingest_occupancy(fixture.context(), fixture.sample(queue, 64)).ok());
  const Epoch epoch = fixture.fabric->epoch();
  QF_REQUIRE(fixture.fabric->shutdown().ok());
  QF_CHECK_CODE(fixture.fabric->invalidate_evidence(queue, fixture.owner, epoch, "late"), Code::shutting_down);
}

// ---- attempt identity and authority -----------------------------------------

QF_TEST(contract_governance, attempt_reused_with_other_drain_evidence_is_a_conflict) {
  Fixture fixture{};
  const QueueId queue = fixture.activate_queue("q0");
  const Generation generation = fixture.generation_of(queue);
  const BackendId first = register_backend(fixture);
  const BackendId second = register_backend(fixture);
  QF_REQUIRE(fixture.fabric->request_drain(fixture.context(), queue, generation).ok());
  const MutationContext attempt = fixture.context();
  const DrainEvidence evidence = drained_report(fixture, first);
  QF_REQUIRE(fixture.fabric->submit_drain_evidence(attempt, queue, generation, evidence).ok());
  auto repeated = fixture.fabric->submit_drain_evidence(attempt, queue, generation, evidence);
  QF_REQUIRE(repeated.ok());
  QF_CHECK(repeated.value().replayed);
  QF_CHECK_CODE(fixture.fabric->submit_drain_evidence(attempt, queue, generation, drained_report(fixture, second)),
                Code::conflict);
}

QF_TEST(contract_governance, attempt_reused_with_another_acknowledgement_is_a_conflict) {
  Fixture fixture{};
  const QueueId queue = fixture.activate_queue("q0");
  const Generation generation = fixture.generation_of(queue);
  const BackendId backend = register_backend(fixture);
  const MutationContext attempt = fixture.context();
  const BackendApplied applied = acknowledgement(fixture, queue, backend);
  QF_REQUIRE(fixture.fabric->acknowledge_backend(attempt, queue, generation, applied).ok());
  auto repeated = fixture.fabric->acknowledge_backend(attempt, queue, generation, applied);
  QF_REQUIRE(repeated.ok());
  QF_CHECK(repeated.value().replayed);
  BackendApplied other = applied;
  other.applied_max_occupancy_bytes = 1;
  QF_CHECK_CODE(fixture.fabric->acknowledge_backend(attempt, queue, generation, other), Code::conflict);
}

QF_TEST(contract_governance, principal_without_a_grant_cannot_touch_a_queue_with_a_no_op) {
  Fixture fixture{};
  const QueueId queue = fixture.activate_queue("q0");
  MutationRequest request{};
  request.kind = MutationKind::no_op;
  request.queue = queue;
  request.expected_generation = fixture.generation_of(queue);
  request.expected_epoch = fixture.fabric->epoch();
  request.principal = fixture.stranger;
  request.provenance = fixture.provenance();
  request.attempt = AttemptId{request.provenance.publisher, request.provenance.sequence.value()};
  QF_CHECK_CODE(fixture.fabric->apply(request), Code::authority_denied);

  request.principal = fixture.owner;
  request.provenance = fixture.provenance();
  request.attempt = AttemptId{request.provenance.publisher, request.provenance.sequence.value()};
  QF_CHECK(fixture.fabric->apply(request).ok());
}

QF_TEST(contract_governance, attempt_memo_shrinks_to_a_smaller_bound) {
  QueueRecord record{};
  for (std::uint64_t counter = 1; counter <= 9; ++counter) {
    AttemptMemo entry{};
    entry.attempt = AttemptId{PublisherId::from_value(1), counter};
    record.remember(entry, counter < 9 ? 64 : 2);
  }
  QF_CHECK_EQ(record.memo.size(), 2ull);
  QF_CHECK(record.find_attempt(AttemptId{PublisherId::from_value(1), 9}) != nullptr);
}

// ---- explanation ------------------------------------------------------------

QF_TEST(contract_governance, names_and_reasons_cannot_forge_an_explanation) {
  Fixture fixture{};
  const std::size_t honest_lines = line_count(explained(fixture, fixture.declare_queue("honest")).render());

  const QueueId queue = fixture.declare_queue("q\n  authority: lifecycle=retired \",\"fenced\":true,\"x\":\"\\");
  QF_REQUIRE(fixture.fabric
                 ->fence_queue(fixture.context(), queue, fixture.generation_of(queue), "a\r\n  fence: fenced=false")
                 .ok());
  const Explanation explanation = explained(fixture, queue);
  const std::string rendered = explanation.render();
  QF_CHECK_EQ(line_count(rendered), honest_lines);
  QF_CHECK(rendered.find("lifecycle=retired") == std::string::npos);
  QF_CHECK(rendered.find("fenced=false") == std::string::npos);
  QF_CHECK(rendered.find('\r') == std::string::npos);
}

QF_TEST(contract_governance, machine_readable_summary_escapes_the_name) {
  Fixture fixture{};
  const QueueId queue = fixture.declare_queue("q\n\",\"fenced\":true,\"x\":\"\\");
  const std::string summary = explained(fixture, queue).to_json_like();
  QF_CHECK_EQ(line_count(summary), 1ull);
  const std::string escaped = "\"name\":\"q\\u000a\\\",\\\"fenced\\\":true,\\\"x\\\":\\\"\\\\\",\"lifecycle\"";
  QF_CHECK(summary.find(escaped) != std::string::npos);
}

QF_TEST(contract_governance, explanation_lists_every_grant_of_the_resource) {
  Fixture fixture{};
  const QueueId queue = fixture.activate_queue("q0");
  QF_REQUIRE(fixture.fabric
                 ->grant_capabilities(fixture.resource, fixture.stranger, to_mask(Capability::retire_queue), fixture.owner,
                                      fixture.fabric->epoch(), fixture.provenance())
                 .ok());
  const std::string rendered = explained(fixture, queue).render();
  QF_CHECK(rendered.find("000000000000bb02") != std::string::npos);

  // As many grants as a resource can hold still fit the bound, and what is not
  // listed is counted.
  for (std::uint64_t index = 2; index < limits::kMaxGrantsPerResource; ++index) {
    QF_REQUIRE(fixture.fabric
                   ->grant_capabilities(fixture.resource, OwnerId::from_value(0x10000 + index),
                                        to_mask(Capability::validate_queue), fixture.owner, fixture.fabric->epoch(),
                                        fixture.provenance())
                   .ok());
  }
  const std::string full = explained(fixture, queue).render();
  QF_CHECK(full.size() <= limits::kMaxExplainBytes);
  QF_CHECK(full.find("grants=256 ") != std::string::npos);
  QF_CHECK(full.find("grants_not_listed=128 ") != std::string::npos);
  QF_CHECK(full.find("failure_reason=") != std::string::npos);
}

QF_TEST(contract_governance, explanation_names_the_missing_acknowledgement) {
  Fixture fixture{};
  const QueueId queue = fixture.activate_queue("q0");
  QF_CHECK_EQ(std::string(explained(fixture, queue).backend_verification.rule), std::string("no-backend-acknowledgement"));
}

QF_TEST(contract_governance, explanation_prints_negative_times_as_they_are) {
  Explanation explanation{};
  explanation.occupancy.observed_at = -5;
  QF_CHECK(explanation.render().find("observed_at_ns=-5 ") != std::string::npos);
}

QF_TEST(contract_governance, reactivated_queue_is_not_explained_as_drained) {
  Fixture fixture{};
  const QueueId queue = fixture.activate_queue("q0");
  walk_to_quiescence(fixture, queue);
  QF_CHECK(explained(fixture, queue).drain_assessment.completable);
  QF_REQUIRE(fixture.fabric->activate_queue(fixture.context(), queue, fixture.generation_of(queue)).ok());
  QF_REQUIRE(fixture.fabric->ingest_occupancy(fixture.context(), fixture.sample(queue, 512)).ok());
  QF_CHECK(!explained(fixture, queue).drain_assessment.completable);
}

// ---- self-audit: a legal state is not a violation ---------------------------

QF_TEST(contract_governance, audit_accepts_a_class_declared_again) {
  Fixture fixture{};
  fixture.activate_queue("q0");
  declare_class_again(fixture);
  QF_CHECK_EQ(violations_of(fixture), std::string());
}

QF_TEST(contract_governance, audit_accepts_a_pool_declared_again) {
  Fixture fixture{};
  fixture.activate_queue("q0");
  QF_REQUIRE(fixture.fabric
                 ->declare_pool(fixture.resource, "pool0", 2u << 20, fixture.owner, fixture.fabric->epoch(),
                                fixture.provenance())
                 .ok());
  QF_CHECK_EQ(violations_of(fixture), std::string());
}

QF_TEST(contract_governance, audit_accepts_a_reactivated_queue) {
  Fixture fixture{};
  const QueueId queue = fixture.activate_queue("q0");
  walk_to_quiescence(fixture, queue);
  QF_REQUIRE(fixture.fabric->activate_queue(fixture.context(), queue, fixture.generation_of(queue)).ok());
  QF_CHECK_EQ(violations_of(fixture), std::string());
}

QF_TEST(contract_governance, audit_accepts_a_queue_that_failed_after_quiescence) {
  Fixture fixture{};
  const QueueId queue = fixture.activate_queue("q0");
  walk_to_quiescence(fixture, queue);
  QF_REQUIRE(fixture.fabric->fail_queue(fixture.context(), queue, fixture.generation_of(queue), "fault").ok());
  QF_CHECK_EQ(violations_of(fixture), std::string());
}

QF_TEST(contract_governance, audit_accepts_a_reservation_of_an_older_generation) {
  Fixture fixture{};
  const QueueId queue = fixture.activate_queue("q0");
  const Generation generation = fixture.generation_of(queue);
  register_backend(fixture);
  auto plan = fixture.fabric->plan_backend_apply(queue, generation, fixture.owner, fixture.provenance());
  QF_REQUIRE(plan.ok());
  QF_REQUIRE(
      fixture.fabric->set_thresholds(fixture.context(), queue, generation, Thresholds{1, 2, 4096, 0, 0}).ok());
  QF_CHECK_EQ(violations_of(fixture), std::string());
}

QF_TEST(contract_governance, audit_accepts_a_quiesced_queue_after_a_restart) {
  const std::string path = qftest::scratch_directory("audit-restart") + "/fabric.qfjournal";
  {
    Fixture fixture{FabricConfig{}, path};
    const QueueId queue = fixture.activate_queue("q0");
    walk_to_quiescence(fixture, queue);
    QF_REQUIRE(fixture.fabric->compact().ok());
    QF_REQUIRE(fixture.fabric->shutdown().ok());
  }
  Fixture restarted{FabricConfig{}, path, nullptr, false};
  const auto queue = restarted.fabric->find_queue(restarted.resource, "q0");
  QF_REQUIRE(queue.ok());
  const auto record = restarted.fabric->queue_record(queue.value());
  QF_REQUIRE(record.ok());
  QF_REQUIRE(record.value().lifecycle == Lifecycle::quiesced);
  QF_CHECK_EQ(violations_of(restarted), std::string());
}

// ---- benchmark --------------------------------------------------------------

#if defined(QF_BENCH_BINARY)
QF_TEST(contract_governance, benchmark_refuses_options_it_does_not_know) {
  const std::string directory = qftest::scratch_directory("bench-options");
  const std::vector<std::vector<std::string>> wrong{{QF_BENCH_BINARY, "--directory", directory},
                                                    {QF_BENCH_BINARY, "--dir"}};
  for (const auto& command : wrong) {
    auto child = ChildProcess::spawn(command, directory);
    QF_REQUIRE(child.ok());
    auto exit_code = child.value().wait();
    QF_REQUIRE(exit_code.ok());
    QF_CHECK_EQ(exit_code.value(), 2);
  }
}
#endif
