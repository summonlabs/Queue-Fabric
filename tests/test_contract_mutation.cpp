// Queue Fabric - vendor-neutral queue lifecycle and occupancy governance runtime.
// Copyright 2026 Summon Software Labs.
// SPDX-License-Identifier: Apache-2.0
//
// The documented promises of the mutation path: saving before acknowledging,
// idempotent attempts, exact binding, drain evidence and reservations.
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <string>
#include <thread>
#include <vector>

#include "qf/fabric.hpp"
#include "qf/journal.hpp"
#include "support/fixture.hpp"
#include "support/test_framework.hpp"

using namespace qf;
using qftest::Fixture;

namespace {

/// A durable fabric whose journal can be told to fail.
struct Saving {
  ManualClock clock{};
  MemoryJournal journal{};
  Fabric fabric;
  OwnerId owner{OwnerId::from_value(0xA1)};
  std::uint64_t sequence{0};
  ResourceId resource{};
  ClassId cls{};
  PoolId pool{};

  static FabricConfig durable() {
    FabricConfig config{};
    config.durable = true;
    return config;
  }

  explicit Saving(IEventSink* sink = nullptr) : fabric(durable(), clock, &journal, sink) {
    QF_REQUIRE(fabric.recover().ok());
    auto declared = fabric.declare_resource("r0", owner, next());
    QF_REQUIRE(declared.ok());
    resource = declared.value();
  }

  void topology() {
    auto gold = fabric.declare_class(resource, "gold", 1, QosRef{}, owner, fabric.epoch(), next());
    QF_REQUIRE(gold.ok());
    cls = gold.value();
    auto buffers = fabric.declare_pool(resource, "pool0", 4096, owner, fabric.epoch(), next());
    QF_REQUIRE(buffers.ok());
    pool = buffers.value();
  }

  Provenance next() {
    Provenance value{};
    value.publisher = PublisherId::from_value(0xB2);
    value.node = NodeId::from_value(0xC3);
    value.incarnation = Incarnation::from_value(1);
    value.epoch = fabric.epoch();
    value.sequence = Sequence::from_value(++sequence);
    value.boot = BootId{7, 9};
    return value;
  }

  MutationContext context() { return MutationContext{owner, next(), fabric.epoch()}; }

  Result<MutationOutcome> declare(const MutationContext& ctx, const std::string& name, std::uint32_t depth = 8) {
    return fabric.declare_queue(ctx, resource, name, depth, ClassBinding{cls, Generation::from_value(1)},
                                PoolRef{pool, Generation::from_value(1), 4096}, Thresholds{1, 2, 4096, 0, 0});
  }

  QueueId validated(const std::string& name) {
    auto declared = declare(context(), name);
    QF_REQUIRE(declared.ok());
    const QueueId queue = declared.value().queue;
    QF_REQUIRE(fabric.validate_queue(context(), queue, Generation::from_value(1)).ok());
    return queue;
  }
};

class Announcements final : public IEventSink {
 public:
  void on_event(const Event& event) override {
    if (event.kind == EventKind::lifecycle_changed && event.lifecycle == Lifecycle::active) {
      ++activations;
    }
  }
  int activations{0};
};

Result<MutationOutcome> publish(Fixture& fixture, const OccupancySample& sample) {
  return fixture.fabric->ingest_occupancy(MutationContext{fixture.owner, sample.provenance, fixture.fabric->epoch()}, sample);
}

Result<MutationOutcome> publish(Fixture& fixture, QueueId queue, std::uint64_t bytes, std::uint64_t packets = 0) {
  return publish(fixture, fixture.sample(queue, bytes, packets));
}

BackendId register_backend(Fixture& fixture, std::uint64_t incarnation) {
  auto backend = fixture.fabric->register_backend(fixture.resource, Incarnation::from_value(incarnation), fixture.owner,
                                                  fixture.fabric->epoch(), fixture.provenance());
  QF_REQUIRE(backend.ok());
  return backend.value();
}

BackendApplied applied_by(Fixture& fixture, QueueId queue, BackendId backend, std::uint64_t incarnation) {
  const auto record = fixture.fabric->queue_record(queue);
  QF_REQUIRE(record.ok());
  BackendApplied applied{};
  applied.known = true;
  applied.backend = backend;
  applied.backend_incarnation = Incarnation::from_value(incarnation);
  applied.epoch = fixture.fabric->epoch();
  applied.applied_class = record.value().def.cls;
  applied.queue_generation = record.value().def.generation;
  return applied;
}

DrainEvidence drained_report(Fixture& fixture, BackendId backend, std::uint64_t incarnation) {
  DrainEvidence evidence{};
  evidence.records = 1;
  evidence.backend.request_accepted = true;
  evidence.backend.reported_drained = true;
  evidence.backend.backend = backend;
  evidence.backend.backend_incarnation = Incarnation::from_value(incarnation);
  evidence.backend.epoch = fixture.fabric->epoch();
  return evidence;
}

/// Walks an active queue to quiescence with complete evidence.
void quiesce(Fixture& fixture, QueueId queue) {
  const Generation generation = fixture.generation_of(queue);
  const BackendId backend = register_backend(fixture, 3);
  QF_REQUIRE(fixture.fabric
                 ->acknowledge_backend(fixture.context(), queue, generation, applied_by(fixture, queue, backend, 3))
                 .ok());
  QF_REQUIRE(fixture.fabric->request_drain(fixture.context(), queue, generation).ok());
  QF_REQUIRE(fixture.fabric
                 ->submit_drain_evidence(fixture.context(), queue, generation, drained_report(fixture, backend, 3))
                 .ok());
  QF_REQUIRE(publish(fixture, queue, 0).ok());
  QF_REQUIRE(fixture.fabric->quiesce_queue(fixture.context(), queue, generation).ok());
}

void redeclare_class(Fixture& fixture) {
  QF_REQUIRE(fixture.fabric
                 ->declare_class(fixture.resource, "gold", 9, QosRef{}, fixture.owner, fixture.fabric->epoch(),
                                 fixture.provenance())
                 .ok());
}

std::string journal_in(const char* directory) { return qftest::scratch_directory(directory) + "/fabric.qfjournal"; }

}  // namespace

// ---- saving before acknowledging --------------------------------------------

QF_TEST(contract_mutation, refused_mutation_is_not_announced) {
  Announcements sink{};
  Saving saving{&sink};
  saving.topology();
  const QueueId queue = saving.validated("q");
  saving.journal.set_sync_failure(true);
  auto refused = saving.fabric.activate_queue(saving.context(), queue, Generation::from_value(1));
  QF_CHECK_CODE(refused, Code::not_durable);
  QF_CHECK_EQ(sink.activations, 0);
  saving.journal.set_sync_failure(false);
  QF_REQUIRE(saving.fabric.activate_queue(saving.context(), queue, Generation::from_value(1)).ok());
  QF_CHECK_EQ(sink.activations, 1);
}

QF_TEST(contract_mutation, attempt_that_could_not_be_saved_can_be_repeated) {
  Saving saving{};
  saving.topology();
  const QueueId queue = saving.validated("q");
  const MutationContext attempt = saving.context();
  saving.journal.set_sync_failure(true);
  QF_CHECK_CODE(saving.fabric.activate_queue(attempt, queue, Generation::from_value(1)), Code::not_durable);
  saving.journal.set_sync_failure(false);
  auto repeated = saving.fabric.activate_queue(attempt, queue, Generation::from_value(1));
  QF_REQUIRE(repeated.ok());
  QF_CHECK(!repeated.value().replayed);
  QF_CHECK(repeated.value().lifecycle == Lifecycle::active);
}

QF_TEST(contract_mutation, refused_fence_uses_up_no_token) {
  Saving saving{};
  saving.topology();
  const QueueId queue = saving.validated("q");
  saving.journal.set_sync_failure(true);
  QF_CHECK_CODE(saving.fabric.fence_queue(saving.context(), queue, Generation::from_value(1), "refused"), Code::not_durable);
  saving.journal.set_sync_failure(false);
  QF_REQUIRE(saving.fabric.fence_queue(saving.context(), queue, Generation::from_value(1), "saved").ok());
  // The replay after a restart numbers the fences that were saved.
  const auto record = saving.fabric.queue_record(queue);
  QF_REQUIRE(record.ok());
  QF_CHECK_EQ(record.value().fence.token, 1ull);
}

QF_TEST(contract_mutation, refused_backend_registration_leaves_no_backend) {
  Saving saving{};
  saving.journal.set_sync_failure(true);
  auto refused = saving.fabric.register_backend(saving.resource, Incarnation::from_value(1), saving.owner,
                                                saving.fabric.epoch(), saving.next());
  QF_CHECK_CODE(refused, Code::not_durable);
  const auto record = saving.fabric.resource_record(saving.resource);
  QF_REQUIRE(record.ok());
  QF_CHECK(record.value().backends.empty());
}

QF_TEST(contract_mutation, refused_class_uses_up_no_identity) {
  Saving saving{};
  saving.journal.set_sync_failure(true);
  QF_CHECK_CODE(saving.fabric.declare_class(saving.resource, "a", 1, QosRef{}, saving.owner, saving.fabric.epoch(), saving.next()),
                Code::not_durable);
  QF_CHECK_CODE(saving.fabric.declare_pool(saving.resource, "a", 1, saving.owner, saving.fabric.epoch(), saving.next()),
                Code::not_durable);
  saving.journal.set_sync_failure(false);
  auto cls = saving.fabric.declare_class(saving.resource, "a", 1, QosRef{}, saving.owner, saving.fabric.epoch(), saving.next());
  auto pool = saving.fabric.declare_pool(saving.resource, "a", 1, saving.owner, saving.fabric.epoch(), saving.next());
  QF_REQUIRE(cls.ok());
  QF_REQUIRE(pool.ok());
  QF_CHECK_EQ(cls.value().value(), 1ull);
  QF_CHECK_EQ(pool.value().value(), 1ull);
}

QF_TEST(contract_mutation, one_failed_save_does_not_stop_the_fabric) {
  Saving saving{};
  saving.journal.set_sync_failure(true);
  QF_CHECK_CODE(saving.fabric.declare_resource("r1", saving.owner, saving.next()), Code::not_durable);
  QF_CHECK_CODE(saving.fabric.advance_epoch(saving.owner, saving.next()), Code::not_durable);
  saving.journal.set_sync_failure(false);
  QF_CHECK(saving.fabric.declare_resource("r1", saving.owner, saving.next()).ok());
  QF_CHECK(saving.fabric.advance_epoch(saving.owner, saving.next()).ok());
}

QF_TEST(contract_mutation, fabric_that_could_not_recover_refuses_mutations) {
  ManualClock clock{};
  JournalConfig journal_config{};
  journal_config.path = qftest::scratch_directory("no-journal");  // a folder is no journal
  FileJournal journal{journal_config};
  Fabric fabric{Saving::durable(), clock, &journal};
  QF_REQUIRE(!fabric.recover().ok());
  MutationContext context{};
  context.principal = OwnerId::from_value(1);
  context.epoch = Epoch::from_value(1);
  context.provenance.publisher = PublisherId::from_value(1);
  context.provenance.node = NodeId::from_value(1);
  context.provenance.incarnation = Incarnation::from_value(1);
  context.provenance.epoch = Epoch::from_value(1);
  context.provenance.sequence = Sequence::from_value(1);
  context.provenance.boot = BootId{1, 1};
  auto refused = fabric.validate_queue(context, QueueId::from_value(1), Generation::from_value(1));
  QF_CHECK_CODE(refused, Code::not_durable);
}

// ---- restart ----------------------------------------------------------------

QF_TEST(contract_mutation, restart_does_not_journal_commits_again) {
  const std::string path = journal_in("mutation-restart-size");
  std::size_t written = 0;
  {
    Fixture fixture{{}, path};
    for (int index = 0; index < 4; ++index) {
      fixture.activate_queue("q" + std::to_string(index));
    }
    written = fixture.file_journal->records().size();
  }
  Fixture restarted{{}, path, nullptr, false};
  QF_CHECK_EQ(restarted.fabric->stats().queues, 4ull);
  // The restart itself only adds the record of the new epoch.
  QF_CHECK_EQ(restarted.file_journal->records().size(), written + 1);
}

QF_TEST(contract_mutation, quiesced_and_retired_queues_stay_so_after_a_restart) {
  const std::string path = journal_in("mutation-restart-terminal");
  QueueId quiesced{};
  QueueId retired{};
  {
    Fixture fixture{{}, path};
    quiesced = fixture.activate_queue("quiesced");
    retired = fixture.activate_queue("retired");
    quiesce(fixture, quiesced);
    quiesce(fixture, retired);
    QF_REQUIRE(fixture.fabric->retire_queue(fixture.context(), retired, fixture.generation_of(retired)).ok());
  }
  Fixture restarted{{}, path, nullptr, false};
  const auto first = restarted.fabric->queue_record(quiesced);
  const auto second = restarted.fabric->queue_record(retired);
  QF_REQUIRE(first.ok());
  QF_REQUIRE(second.ok());
  QF_CHECK(first.value().lifecycle == Lifecycle::quiesced);
  QF_CHECK(second.value().lifecycle == Lifecycle::retired);
}

QF_TEST(contract_mutation, committed_work_outlives_the_grant_it_was_made_with) {
  const std::string path = journal_in("mutation-restart-grant");
  QueueId queue{};
  {
    Fixture fixture{{}, path};
    const auto grant = [&](std::uint32_t capabilities) {
      return fixture.fabric->grant_capabilities(fixture.resource, fixture.stranger, capabilities, fixture.owner,
                                                fixture.fabric->epoch(), fixture.provenance());
    };
    QF_REQUIRE(grant(to_mask(Capability::declare_queue) | to_mask(Capability::validate_queue)).ok());
    MutationContext context{fixture.stranger, fixture.provenance(), fixture.fabric->epoch()};
    auto declared = fixture.fabric->declare_queue(context, fixture.resource, "q", 8,
                                                  ClassBinding{fixture.class_id, fixture.class_generation},
                                                  PoolRef{fixture.pool_id, fixture.pool_generation, 4096}, Thresholds{});
    QF_REQUIRE(declared.ok());
    queue = declared.value().queue;
    context.provenance = fixture.provenance();
    QF_REQUIRE(fixture.fabric->validate_queue(context, queue, Generation::from_value(1)).ok());
    QF_REQUIRE(grant(0).ok());
  }
  Fixture restarted{{}, path, nullptr, false};
  const auto record = restarted.fabric->queue_record(queue);
  QF_REQUIRE(record.ok());
  QF_CHECK(record.value().lifecycle == Lifecycle::validated);
  QF_CHECK_EQ(restarted.fabric->recovery_report().mutations_rejected, 0ull);
}

QF_TEST(contract_mutation, long_fence_reason_survives_a_restart) {
  const std::string path = journal_in("mutation-restart-reason");
  QueueId queue{};
  {
    Fixture fixture{{}, path};
    queue = fixture.activate_queue("q");
    const MutationContext context = fixture.context();
    MutationRequest request{};
    request.kind = MutationKind::fence_queue;
    request.queue = queue;
    request.expected_generation = fixture.generation_of(queue);
    request.expected_epoch = context.epoch;
    request.principal = context.principal;
    request.provenance = context.provenance;
    request.attempt = AttemptId{context.provenance.publisher, context.provenance.sequence.value()};
    request.payload = FencePayload{true, std::string(limits::kMaxReasonChars + 20, 'x')};
    QF_REQUIRE(fixture.fabric->apply(request).ok());
  }
  Fixture restarted{{}, path, nullptr, false};
  const auto record = restarted.fabric->queue_record(queue);
  QF_REQUIRE(record.ok());
  QF_CHECK(record.value().fenced());
}

QF_TEST(contract_mutation, configured_bounds_cannot_exceed_what_can_be_read_back) {
  const std::string path = journal_in("mutation-restart-memo");
  FabricConfig config{};
  config.limits.max_attempt_memo = limits::kMaxAttemptMemoPerQueue * 4;
  QueueId queue{};
  {
    Fixture fixture{config, path};
    queue = fixture.activate_queue("q");
    for (std::size_t index = 0; index < limits::kMaxAttemptMemoPerQueue + 8; ++index) {
      QF_REQUIRE(publish(fixture, queue, 16).ok());
    }
    QF_REQUIRE(fixture.fabric->compact().ok());
  }
  Fixture restarted{config, path, nullptr, false};
  QF_CHECK(restarted.fabric->queue_record(queue).ok());
}

QF_TEST(contract_mutation, class_group_that_cannot_be_saved_is_refused) {
  const std::string path = journal_in("mutation-restart-group");
  {
    Fixture fixture{{}, path};
    QosRef qos{};
    qos.group.assign(limits::kMaxNameChars + 1, 'g');
    auto refused = fixture.fabric->declare_class(fixture.resource, "silver", 1, qos, fixture.owner,
                                                 fixture.fabric->epoch(), fixture.provenance());
    QF_CHECK_CODE(refused, Code::out_of_range);
    fixture.activate_queue("q");
  }
  Fixture restarted{{}, path, nullptr, false};
  QF_CHECK_EQ(restarted.fabric->stats().queues, 1ull);
}

// ---- idempotent attempts ----------------------------------------------------

QF_TEST(contract_mutation, declaration_reused_with_other_content_is_a_conflict) {
  Saving saving{};
  saving.topology();
  const MutationContext attempt = saving.context();
  auto declared = saving.declare(attempt, "q", 8);
  QF_REQUIRE(declared.ok());
  QF_CHECK_CODE(saving.declare(attempt, "q", 16), Code::conflict);
  QF_CHECK_CODE(saving.declare(attempt, "other", 8), Code::conflict);
  auto repeated = saving.declare(attempt, "q", 8);
  QF_REQUIRE(repeated.ok());
  QF_CHECK(repeated.value().replayed);
  QF_CHECK(repeated.value().queue == declared.value().queue);
}

QF_TEST(contract_mutation, repeated_attempt_returns_the_generation_it_made) {
  Fixture fixture{};
  const MutationContext declaration = fixture.context();
  const auto declare = [&] {
    return fixture.fabric->declare_queue(declaration, fixture.resource, "q", 8,
                                         ClassBinding{fixture.class_id, fixture.class_generation},
                                         PoolRef{fixture.pool_id, fixture.pool_generation, 4096}, Thresholds{1, 2, 3, 0, 0});
  };
  auto declared = declare();
  QF_REQUIRE(declared.ok());
  const QueueId queue = declared.value().queue;
  const MutationContext first = fixture.context();
  QF_REQUIRE(fixture.fabric->set_thresholds(first, queue, Generation::from_value(1), Thresholds{1, 2, 4, 0, 0}).ok());
  QF_REQUIRE(
      fixture.fabric->set_thresholds(fixture.context(), queue, Generation::from_value(2), Thresholds{1, 2, 5, 0, 0}).ok());
  // Answering with generation 3 would hide the change in between from the caller.
  auto repeated = fixture.fabric->set_thresholds(first, queue, Generation::from_value(1), Thresholds{1, 2, 4, 0, 0});
  QF_REQUIRE(repeated.ok());
  QF_CHECK(repeated.value().replayed);
  QF_CHECK_EQ(repeated.value().generation.value(), 2ull);
  auto again = declare();
  QF_REQUIRE(again.ok());
  QF_CHECK_EQ(again.value().generation.value(), 1ull);
}

QF_TEST(contract_mutation, stranger_cannot_spoil_the_attempt_of_another) {
  Fixture fixture{};
  const QueueId queue = fixture.declare_queue("q");
  const MutationContext attempt = fixture.context();
  QF_REQUIRE(fixture.fabric->validate_queue(attempt, queue, Generation::from_value(1)).ok());
  const MutationContext foreign{fixture.stranger, attempt.provenance, attempt.epoch};
  QF_CHECK_CODE(fixture.fabric->activate_queue(foreign, queue, Generation::from_value(1)), Code::authority_denied);
  auto repeated = fixture.fabric->validate_queue(attempt, queue, Generation::from_value(1));
  QF_REQUIRE(repeated.ok());
  QF_CHECK(repeated.value().replayed);
}

QF_TEST(contract_mutation, refusals_of_a_stranger_do_not_push_outcomes_out_of_the_memo) {
  Fixture fixture{};
  const QueueId queue = fixture.declare_queue("q");
  const MutationContext attempt = fixture.context();
  QF_REQUIRE(fixture.fabric->validate_queue(attempt, queue, Generation::from_value(1)).ok());
  for (std::size_t index = 0; index < limits::kMaxAttemptMemoPerQueue + 1; ++index) {
    MutationContext foreign{fixture.stranger, attempt.provenance, attempt.epoch};
    foreign.provenance.publisher = PublisherId::from_value(0xBAD);
    foreign.provenance.sequence = Sequence::from_value(index + 1);
    QF_CHECK_CODE(fixture.fabric->activate_queue(foreign, queue, Generation::from_value(1)), Code::authority_denied);
  }
  auto repeated = fixture.fabric->validate_queue(attempt, queue, Generation::from_value(1));
  QF_REQUIRE(repeated.ok());
  QF_CHECK(repeated.value().replayed);
}

QF_TEST(contract_mutation, restarted_publisher_numbers_its_observations_anew) {
  const std::string path = journal_in("mutation-restarted-publisher");
  QueueId queue{};
  {
    Fixture fixture{{}, path};
    queue = fixture.activate_queue("q");
    const std::uint64_t used = fixture.sequence;
    QF_REQUIRE(fixture.fabric->compact().ok());
    fixture.new_incarnation();
    // The first numbers of the new life are the ones of the declaration, the
    // validation and the activation in the previous one.
    while (fixture.sequence < used) {
      QF_CHECK(publish(fixture, queue, 64).ok());
    }
    fixture.new_incarnation();
    fixture.sequence = used - 1;
    QF_REQUIRE(fixture.fabric->fence_queue(fixture.context(), queue, fixture.generation_of(queue), "maintenance").ok());
  }
  // What was accepted from the new life is also accepted by the recovery.
  Fixture restarted{{}, path, nullptr, false};
  const auto record = restarted.fabric->queue_record(queue);
  QF_REQUIRE(record.ok());
  QF_CHECK(record.value().fenced());
}

QF_TEST(contract_mutation, repeated_class_or_pool_declaration_changes_nothing) {
  Fixture fixture{};
  const QueueId queue = fixture.activate_queue("q");
  const Provenance cls = fixture.provenance();
  const Provenance pool = fixture.provenance();
  const auto declare_class = [&](std::uint32_t priority) {
    return fixture.fabric->declare_class(fixture.resource, "gold", priority, QosRef{}, fixture.owner, fixture.fabric->epoch(), cls);
  };
  const auto declare_pool = [&](std::uint64_t capacity) {
    return fixture.fabric->declare_pool(fixture.resource, "pool0", capacity, fixture.owner, fixture.fabric->epoch(), pool);
  };
  QF_REQUIRE(declare_class(9).ok());
  QF_REQUIRE(declare_pool(4096).ok());
  QF_REQUIRE(fixture.fabric
                 ->rebind_class(fixture.context(), queue, Generation::from_value(1),
                                ClassBinding{fixture.class_id, Generation::from_value(2)})
                 .ok());
  QF_CHECK(declare_class(9).ok());
  QF_CHECK(declare_pool(4096).ok());
  QF_CHECK_CODE(declare_class(3), Code::conflict);
  QF_CHECK_CODE(declare_pool(1), Code::conflict);
  const auto record = fixture.fabric->resource_record(fixture.resource);
  QF_REQUIRE(record.ok());
  QF_CHECK_EQ(record.value().classes.front().generation.value(), 2ull);
  QF_CHECK_EQ(record.value().pools.front().generation.value(), 2ull);
}

// ---- exact class binding ----------------------------------------------------

QF_TEST(contract_mutation, superseded_class_binding_cannot_validate_or_activate_again) {
  Fixture fixture{};
  const QueueId validated = fixture.declare_queue("validated");
  QF_REQUIRE(fixture.fabric->validate_queue(fixture.context(), validated, Generation::from_value(1)).ok());
  const QueueId active = fixture.activate_queue("active");
  redeclare_class(fixture);
  QF_CHECK_CODE(fixture.fabric->validate_queue(fixture.context(), validated, Generation::from_value(1)), Code::stale_generation);
  QF_CHECK_CODE(fixture.fabric->activate_queue(fixture.context(), active, Generation::from_value(1)), Code::stale_generation);
}

QF_TEST(contract_mutation, acknowledgement_under_a_superseded_class_is_refused) {
  Fixture fixture{};
  const QueueId queue = fixture.activate_queue("q");
  const BackendId backend = register_backend(fixture, 5);
  auto plan = fixture.fabric->plan_backend_apply(queue, Generation::from_value(1), fixture.owner, fixture.provenance());
  QF_REQUIRE(plan.ok());
  redeclare_class(fixture);
  const BackendApplied applied = applied_by(fixture, queue, backend, 5);
  QF_CHECK_CODE(fixture.fabric->acknowledge_backend(fixture.context(), queue, Generation::from_value(1), applied),
                Code::stale_generation);
  QF_CHECK_CODE(fixture.fabric->commit_backend_apply(plan.value(), applied, fixture.provenance()), Code::stale_generation);
  const auto record = fixture.fabric->queue_record(queue);
  QF_REQUIRE(record.ok());
  QF_CHECK(!record.value().applied.known);
  QF_CHECK(record.value().stale());
}

QF_TEST(contract_mutation, observation_does_not_replace_a_missing_rebinding) {
  Fixture fixture{};
  const QueueId queue = fixture.activate_queue("q");
  redeclare_class(fixture);
  QF_REQUIRE(publish(fixture, queue, 64).ok());
  auto record = fixture.fabric->queue_record(queue);
  QF_REQUIRE(record.ok());
  QF_CHECK(record.value().stale());
  QF_REQUIRE(fixture.fabric
                 ->rebind_class(fixture.context(), queue, Generation::from_value(1),
                                ClassBinding{fixture.class_id, Generation::from_value(2)})
                 .ok());
  QF_REQUIRE(publish(fixture, queue, 64).ok());
  record = fixture.fabric->queue_record(queue);
  QF_REQUIRE(record.ok());
  QF_CHECK(!record.value().stale());
}

// ---- occupancy --------------------------------------------------------------

QF_TEST(contract_mutation, observation_that_arrives_late_is_not_fresh) {
  Fixture fixture{};
  const QueueId queue = fixture.activate_queue("q");
  QF_REQUIRE(fixture.fabric->invalidate_evidence(queue, fixture.owner, fixture.fabric->epoch(), "publisher lost").ok());
  fixture.clock.advance(60ll * limits::kNanosPerSecond);
  OccupancySample late = fixture.sample(queue, 64);
  late.observed_at = 0;
  QF_REQUIRE(publish(fixture, late).ok());
  const auto record = fixture.fabric->queue_record(queue);
  QF_REQUIRE(record.ok());
  QF_CHECK(record.value().occupancy.freshness == Freshness::stale_age);
  QF_CHECK(record.value().stale());
}

QF_TEST(contract_mutation, no_future_date_is_accepted_without_an_allowance) {
  FabricConfig config{};
  config.occupancy.max_future_skew = 0;
  Fixture fixture{config};
  const QueueId queue = fixture.activate_queue("q");
  OccupancySample ahead = fixture.sample(queue, 64);
  ahead.observed_at = fixture.clock.now_nanos() + 3600ll * limits::kNanosPerSecond;
  QF_CHECK_CODE(publish(fixture, ahead), Code::stale_occupancy);
  QF_CHECK(publish(fixture, queue, 64).ok());
}

QF_TEST(contract_mutation, quiesced_queue_stays_at_zero) {
  Fixture fixture{};
  const QueueId queue = fixture.activate_queue("q");
  quiesce(fixture, queue);
  QF_CHECK_CODE(publish(fixture, queue, 64, 1), Code::lifecycle_violation);
  std::vector<std::string> violations;
  QF_CHECK_EQ(fixture.fabric->validate_invariants(violations), 0ull);
  QF_REQUIRE(fixture.fabric->activate_queue(fixture.context(), queue, fixture.generation_of(queue)).ok());
  QF_CHECK(publish(fixture, queue, 64, 1).ok());
}

QF_TEST(contract_mutation, refused_observations_are_counted) {
  Fixture fixture{};
  const QueueId queue = fixture.activate_queue("q");
  OccupancySample stale = fixture.sample(queue, 64);
  stale.queue_generation = Generation::from_value(9);
  QF_CHECK_CODE(publish(fixture, stale), Code::stale_generation);
  QF_CHECK_EQ(fixture.fabric->stats().occupancy_rejected, 1ull);
}

QF_TEST(contract_mutation, every_event_is_counted_under_load) {
  Fixture fixture{};
  constexpr std::uint64_t kThreads = 16;
  constexpr std::uint64_t kRounds = 6000;
  std::vector<QueueId> queues;
  for (std::uint64_t index = 0; index < kThreads; ++index) {
    queues.push_back(fixture.activate_queue("q" + std::to_string(index)));
  }
  const std::uint64_t before = fixture.fabric->stats().events_emitted;
  const Epoch epoch = fixture.fabric->epoch();
  std::atomic<std::uint64_t> accepted{0};
  std::vector<std::thread> threads;
  for (std::uint64_t index = 0; index < kThreads; ++index) {
    threads.emplace_back([&, index] {
      OccupancySample sample{};
      sample.queue = queues[static_cast<std::size_t>(index)];
      sample.queue_generation = Generation::from_value(1);
      sample.bytes = 1;
      sample.epoch = epoch;
      sample.provenance.publisher = PublisherId::from_value(0x9000 + index);
      sample.provenance.node = NodeId::from_value(1);
      sample.provenance.incarnation = Incarnation::from_value(1);
      sample.provenance.epoch = epoch;
      sample.provenance.boot = BootId{1, 1};
      for (std::uint64_t round = 1; round <= kRounds; ++round) {
        sample.sequence = Sequence::from_value(round);
        sample.provenance.sequence = sample.sequence;
        if (fixture.fabric->ingest_occupancy(MutationContext{fixture.owner, sample.provenance, epoch}, sample).ok()) {
          accepted.fetch_add(1);
        }
      }
    });
  }
  for (auto& thread : threads) {
    thread.join();
  }
  QF_CHECK_EQ(accepted.load(), kThreads * kRounds);
  // One event for the observation and one for the applied mutation.
  QF_CHECK_EQ(fixture.fabric->stats().events_emitted - before, 2 * kThreads * kRounds);
}

// ---- drain evidence ---------------------------------------------------------

QF_TEST(contract_mutation, zero_observation_counts_in_either_order) {
  Fixture fixture{};
  const QueueId queue = fixture.activate_queue("q");
  const Generation generation = fixture.generation_of(queue);
  const BackendId backend = register_backend(fixture, 3);
  QF_REQUIRE(
      fixture.fabric->acknowledge_backend(fixture.context(), queue, generation, applied_by(fixture, queue, backend, 3)).ok());
  QF_REQUIRE(fixture.fabric->request_drain(fixture.context(), queue, generation).ok());
  QF_REQUIRE(publish(fixture, queue, 0).ok());
  QF_REQUIRE(
      fixture.fabric->submit_drain_evidence(fixture.context(), queue, generation, drained_report(fixture, backend, 3)).ok());
  QF_CHECK(fixture.fabric->quiesce_queue(fixture.context(), queue, generation).ok());
}

QF_TEST(contract_mutation, claimed_zero_observation_does_not_replace_a_real_one) {
  Fixture fixture{};
  const QueueId queue = fixture.activate_queue("q");
  const Generation generation = fixture.generation_of(queue);
  const BackendId backend = register_backend(fixture, 3);
  QF_REQUIRE(
      fixture.fabric->acknowledge_backend(fixture.context(), queue, generation, applied_by(fixture, queue, backend, 3)).ok());
  // Taken before the drain request, by a clock that runs slightly ahead.
  OccupancySample early = fixture.sample(queue, 0);
  early.observed_at = fixture.clock.now_nanos() + limits::kNanosPerSecond / 2;
  QF_REQUIRE(publish(fixture, early).ok());
  fixture.clock.advance(limits::kNanosPerSecond / 10);
  QF_REQUIRE(fixture.fabric->request_drain(fixture.context(), queue, generation).ok());
  DrainEvidence evidence = drained_report(fixture, backend, 3);
  evidence.occupancy_zero_observed = true;
  QF_REQUIRE(fixture.fabric->submit_drain_evidence(fixture.context(), queue, generation, evidence).ok());
  QF_CHECK_CODE(fixture.fabric->quiesce_queue(fixture.context(), queue, generation), Code::drain_incomplete);
}

QF_TEST(contract_mutation, new_definition_needs_new_drain_evidence) {
  Fixture fixture{};
  const QueueId queue = fixture.activate_queue("q");
  const BackendId backend = register_backend(fixture, 3);
  QF_REQUIRE(fixture.fabric->request_drain(fixture.context(), queue, Generation::from_value(1)).ok());
  QF_REQUIRE(fixture.fabric
                 ->submit_drain_evidence(fixture.context(), queue, Generation::from_value(1), drained_report(fixture, backend, 3))
                 .ok());
  QF_REQUIRE(
      fixture.fabric->set_thresholds(fixture.context(), queue, Generation::from_value(1), Thresholds{1, 2, 99, 0, 0}).ok());
  const Generation generation = Generation::from_value(2);
  QF_REQUIRE(
      fixture.fabric->acknowledge_backend(fixture.context(), queue, generation, applied_by(fixture, queue, backend, 3)).ok());
  QF_REQUIRE(publish(fixture, queue, 0).ok());
  QF_CHECK_CODE(fixture.fabric->quiesce_queue(fixture.context(), queue, generation), Code::drain_incomplete);
  QF_REQUIRE(
      fixture.fabric->submit_drain_evidence(fixture.context(), queue, generation, drained_report(fixture, backend, 3)).ok());
  QF_REQUIRE(publish(fixture, queue, 0).ok());
  QF_CHECK(fixture.fabric->quiesce_queue(fixture.context(), queue, generation).ok());
}

QF_TEST(contract_mutation, activating_a_draining_queue_ends_the_drain) {
  Fixture fixture{};
  const QueueId queue = fixture.activate_queue("q");
  const Generation generation = fixture.generation_of(queue);
  const BackendId backend = register_backend(fixture, 3);
  QF_REQUIRE(fixture.fabric->request_drain(fixture.context(), queue, generation).ok());
  QF_REQUIRE(fixture.fabric->activate_queue(fixture.context(), queue, generation).ok());
  const auto record = fixture.fabric->queue_record(queue);
  QF_REQUIRE(record.ok());
  QF_CHECK(record.value().drain.phase == DrainPhase::idle);
  QF_CHECK_CODE(
      fixture.fabric->submit_drain_evidence(fixture.context(), queue, generation, drained_report(fixture, backend, 3)),
      Code::drain_incomplete);
}

// ---- reservations -----------------------------------------------------------

QF_TEST(contract_mutation, refused_commit_leaves_the_reservation_unfinished) {
  const std::string path = journal_in("mutation-refused-commit");
  {
    Fixture fixture{{}, path};
    const QueueId queue = fixture.activate_queue("q");
    const BackendId backend = register_backend(fixture, 5);
    auto plan = fixture.fabric->plan_backend_apply(queue, Generation::from_value(1), fixture.owner, fixture.provenance());
    QF_REQUIRE(plan.ok());
    // The acknowledgement names an incarnation that is not the live one.
    QF_CHECK_CODE(fixture.fabric->commit_backend_apply(plan.value(), applied_by(fixture, queue, backend, 4), fixture.provenance()),
                  Code::stale_incarnation);
    QF_CHECK_EQ(fixture.fabric->pending_plans().size(), 1ull);
  }
  Fixture restarted{{}, path, nullptr, false};
  QF_CHECK_EQ(restarted.fabric->recovery_report().orphaned_begins, 1ull);
}

QF_TEST(contract_mutation, repeated_commit_returns_its_original_outcome) {
  Fixture fixture{};
  const QueueId queue = fixture.activate_queue("q");
  const BackendId backend = register_backend(fixture, 5);
  auto plan = fixture.fabric->plan_backend_apply(queue, Generation::from_value(1), fixture.owner, fixture.provenance());
  QF_REQUIRE(plan.ok());
  const BackendApplied applied = applied_by(fixture, queue, backend, 5);
  QF_REQUIRE(fixture.fabric->commit_backend_apply(plan.value(), applied, fixture.provenance()).ok());
  auto repeated = fixture.fabric->commit_backend_apply(plan.value(), applied, fixture.provenance());
  QF_REQUIRE(repeated.ok());
  QF_CHECK(repeated.value().replayed);
}

QF_TEST(contract_mutation, commit_applies_only_to_what_was_reserved) {
  Fixture fixture{};
  const QueueId reserved = fixture.activate_queue("reserved");
  const QueueId other = fixture.activate_queue("other");
  const BackendId backend = register_backend(fixture, 5);
  auto plan = fixture.fabric->plan_backend_apply(reserved, Generation::from_value(1), fixture.owner, fixture.provenance());
  QF_REQUIRE(plan.ok());
  BackendPlan changed = plan.value();
  changed.queue = other;
  const BackendApplied applied = applied_by(fixture, other, backend, 5);
  QF_CHECK_CODE(fixture.fabric->commit_backend_apply(changed, applied, fixture.provenance()), Code::conflict);
  QF_CHECK_CODE(fixture.fabric->abort_backend_apply(changed, "wrong queue"), Code::conflict);
  const auto record = fixture.fabric->queue_record(other);
  QF_REQUIRE(record.ok());
  QF_CHECK(!record.value().applied.known);
  QF_CHECK_EQ(fixture.fabric->pending_plans().size(), 1ull);
}

QF_TEST(contract_mutation, reservation_of_a_superseded_epoch_cannot_be_committed) {
  Fixture fixture{};
  const QueueId queue = fixture.activate_queue("q");
  const BackendId backend = register_backend(fixture, 5);
  auto plan = fixture.fabric->plan_backend_apply(queue, Generation::from_value(1), fixture.owner, fixture.provenance());
  QF_REQUIRE(plan.ok());
  QF_REQUIRE(fixture.fabric->advance_epoch(fixture.owner, fixture.provenance()).ok());
  QF_CHECK_CODE(fixture.fabric->commit_backend_apply(plan.value(), applied_by(fixture, queue, backend, 5), fixture.provenance()),
                Code::stale_epoch);
}

// ---- bounds -----------------------------------------------------------------

QF_TEST(contract_mutation, withdrawn_grants_and_dead_backends_free_their_place) {
  FabricConfig config{};
  config.limits.max_grants_per_resource = 2;  // the owner and one more
  config.limits.max_resources = 2;            // also bounds the backends of a resource
  Fixture fixture{config};
  for (std::uint64_t index = 1; index <= 4; ++index) {
    const OwnerId grantee = OwnerId::from_value(0x100 + index);
    const auto grant = [&](std::uint32_t capabilities) {
      return fixture.fabric->grant_capabilities(fixture.resource, grantee, capabilities, fixture.owner,
                                                fixture.fabric->epoch(), fixture.provenance());
    };
    QF_CHECK(grant(to_mask(Capability::validate_queue)).ok());
    QF_CHECK(grant(0).ok());
    auto backend = fixture.fabric->register_backend(fixture.resource, Incarnation::from_value(index), fixture.owner,
                                                    fixture.fabric->epoch(), fixture.provenance());
    QF_REQUIRE(backend.ok());
    QF_CHECK(fixture.fabric
                 ->mark_backend_dead(backend.value(), Incarnation::from_value(index), fixture.owner, fixture.fabric->epoch())
                 .ok());
  }
}
