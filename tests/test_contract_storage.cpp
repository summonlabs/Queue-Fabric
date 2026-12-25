// Queue Fabric - vendor-neutral queue lifecycle and occupancy governance runtime.
// Copyright 2026 Summon Software Labs.
// SPDX-License-Identifier: Apache-2.0
//
// Durable state: what a refused write leaves behind, damage in every place of
// the journal, restoring committed state, bounds, and two owners of one file.
#include <atomic>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <limits>
#include <string>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

#include "qf/checked.hpp"
#include "qf/fabric.hpp"
#include "qf/hash.hpp"
#include "qf/journal.hpp"
#include "qf/serialize.hpp"
#include "support/fixture.hpp"
#include "support/test_framework.hpp"

#ifdef _WIN32
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>

#include <winioctl.h>
#else
#include <csignal>
#include <sys/resource.h>
#endif

using namespace qf;
using qftest::Fixture;

namespace {

constexpr std::size_t kHeader = 40;
constexpr std::size_t kPrefix = 10;

std::string journal_in(const std::string& name) { return qftest::scratch_directory(name) + "/fabric.qfjournal"; }

std::vector<std::uint8_t> read_bytes(const std::string& path) {
  std::ifstream stream(path, std::ios::binary);
  QF_REQUIRE(stream.good());
  std::vector<std::uint8_t> data;
  char byte = 0;
  while (stream.get(byte)) {
    data.push_back(static_cast<std::uint8_t>(byte));
  }
  return data;
}

void write_bytes(const std::string& path, const std::vector<std::uint8_t>& data) {
  std::ofstream stream(path, std::ios::binary | std::ios::trunc);
  QF_REQUIRE(stream.good());
  stream.write(reinterpret_cast<const char*>(data.data()), static_cast<std::streamsize>(data.size()));
}

void push_u32(std::vector<std::uint8_t>& out, std::uint32_t value) {
  for (int i = 0; i < 4; ++i) {
    out.push_back(static_cast<std::uint8_t>((value >> (8 * i)) & 0xFFu));
  }
}

/// Appends an intact record of any type to a journal file nobody has open.
void append_raw_record(const std::string& path, std::uint16_t type, const std::vector<std::uint8_t>& payload) {
  std::vector<std::uint8_t> data = read_bytes(path);
  const std::size_t at = data.size();
  data.push_back(static_cast<std::uint8_t>(type & 0xFFu));
  data.push_back(static_cast<std::uint8_t>(type >> 8));
  push_u32(data, static_cast<std::uint32_t>(payload.size()));
  push_u32(data, crc32c_extend(crc32c(data.data() + at, 6), payload.data(), payload.size()));
  data.insert(data.end(), payload.begin(), payload.end());
  write_bytes(path, data);
}

FabricConfig durable_config() {
  FabricConfig config{};
  config.durable = true;
  return config;
}

/// A fabric with its own journal bounds and configuration.
struct Store {
  ManualClock clock{};
  FileJournal journal;
  Fabric fabric;
  OwnerId owner{OwnerId::from_value(0xAA01)};
  ResourceId resource{};
  ClassId cls{};
  PoolId pool{};
  std::uint64_t incarnation{1};
  std::uint64_t sequence{0};

  explicit Store(JournalConfig journal_config, FabricConfig config = durable_config(), std::uint64_t life = 1)
      : journal(std::move(journal_config)), fabric(std::move(config), clock, &journal, nullptr), incarnation(life) {}

  MutationContext context() {
    ++sequence;
    MutationContext ctx{};
    ctx.principal = owner;
    ctx.epoch = fabric.epoch();
    ctx.provenance.publisher = PublisherId::from_value(0xCC03);
    ctx.provenance.node = NodeId::from_value(0xDD04);
    ctx.provenance.incarnation = Incarnation::from_value(incarnation);
    ctx.provenance.epoch = fabric.epoch();
    ctx.provenance.sequence = Sequence::from_value(sequence);
    ctx.provenance.boot = BootId{0x1234, incarnation};
    return ctx;
  }

  void bootstrap() {
    auto declared = fabric.declare_resource("fabric0", owner, context().provenance);
    QF_REQUIRE(declared.ok());
    resource = declared.value();
    auto gold = fabric.declare_class(resource, "gold", 7, QosRef{}, owner, fabric.epoch(), context().provenance);
    QF_REQUIRE(gold.ok());
    cls = gold.value();
    auto shared = fabric.declare_pool(resource, "pool0", 1u << 20, owner, fabric.epoch(), context().provenance);
    QF_REQUIRE(shared.ok());
    pool = shared.value();
  }

  Result<MutationOutcome> declare(const std::string& name) {
    return fabric.declare_queue(context(), resource, name, 64, ClassBinding{cls, Generation::from_value(1)},
                                PoolRef{pool, Generation::from_value(1), 1u << 20}, Thresholds{1, 2, 3, 0, 0});
  }
};

JournalConfig bounded(const std::string& path, std::uint64_t max_file_bytes) {
  JournalConfig config{};
  config.path = path;
  config.max_file_bytes = max_file_bytes;
  return config;
}

/// While it lives, every write behind the present end of the file fails.
class WriteBlocker {
 public:
  explicit WriteBlocker(const std::string& path) {
    const std::uint64_t size = std::filesystem::file_size(path);
#ifdef _WIN32
    handle_ = ::CreateFileW(std::filesystem::path(path).c_str(), GENERIC_READ, FILE_SHARE_READ | FILE_SHARE_WRITE, nullptr,
                            OPEN_EXISTING, 0, nullptr);
    range_.Offset = static_cast<DWORD>(size & 0xFFFFFFFFu);
    range_.OffsetHigh = static_cast<DWORD>(size >> 32);
    active_ = handle_ != INVALID_HANDLE_VALUE &&
              ::LockFileEx(handle_, LOCKFILE_EXCLUSIVE_LOCK | LOCKFILE_FAIL_IMMEDIATELY, 0, 1u << 30, 0, &range_) != 0;
#else
    std::signal(SIGXFSZ, SIG_IGN);
    active_ = ::getrlimit(RLIMIT_FSIZE, &before_) == 0;
    rlimit limited = before_;
    limited.rlim_cur = static_cast<rlim_t>(size);
    active_ = active_ && ::setrlimit(RLIMIT_FSIZE, &limited) == 0;
#endif
  }
  WriteBlocker(const WriteBlocker&) = delete;
  WriteBlocker& operator=(const WriteBlocker&) = delete;
  ~WriteBlocker() {
#ifdef _WIN32
    if (handle_ != INVALID_HANDLE_VALUE) {
      if (active_) {
        ::UnlockFileEx(handle_, 0, 1u << 30, 0, &range_);
      }
      ::CloseHandle(handle_);
    }
#else
    ::setrlimit(RLIMIT_FSIZE, &before_);
#endif
  }
  [[nodiscard]] bool active() const noexcept { return active_; }

 private:
#ifdef _WIN32
  HANDLE handle_{INVALID_HANDLE_VALUE};
  OVERLAPPED range_{};
#else
  rlimit before_{};
#endif
  bool active_{false};
};

/// Drains a queue with complete evidence and quiesces it.
void quiesce(Fixture& fixture, QueueId queue) {
  const Incarnation incarnation = Incarnation::from_value(3);
  auto backend = fixture.fabric->register_backend(fixture.resource, incarnation, fixture.owner, fixture.fabric->epoch(),
                                                  fixture.provenance());
  QF_REQUIRE(backend.ok());
  const Generation generation = fixture.generation_of(queue);
  BackendApplied applied{};
  applied.known = true;
  applied.backend = backend.value();
  applied.backend_incarnation = incarnation;
  applied.epoch = fixture.fabric->epoch();
  applied.sequence = Sequence::from_value(1);
  applied.applied_class = ClassBinding{fixture.class_id, fixture.class_generation};
  applied.queue_generation = generation;
  QF_REQUIRE(fixture.fabric->acknowledge_backend(fixture.context(), queue, generation, applied).ok());
  QF_REQUIRE(fixture.fabric->request_drain(fixture.context(), queue, generation).ok());
  QF_REQUIRE(fixture.fabric->ingest_occupancy(fixture.context(), fixture.sample(queue, 0, 0)).ok());
  DrainEvidence evidence{};
  evidence.records = 2;
  evidence.backend.request_accepted = true;
  evidence.backend.reported_drained = true;
  evidence.backend.backend = backend.value();
  evidence.backend.backend_incarnation = incarnation;
  evidence.backend.epoch = fixture.fabric->epoch();
  evidence.backend.sequence = Sequence::from_value(2);
  evidence.occupancy_zero_observed = true;
  evidence.zero_sequence = Sequence::from_value(1);
  QF_REQUIRE(fixture.fabric->submit_drain_evidence(fixture.context(), queue, generation, evidence).ok());
  QF_REQUIRE(fixture.fabric->quiesce_queue(fixture.context(), queue, generation).ok());
}

}  // namespace

// ---- refused writes ---------------------------------------------------------

QF_TEST(contract_storage, refused_mutation_leaves_no_record) {
  ManualClock clock{};
  MemoryJournal journal{};
  Fabric fabric{durable_config(), clock, &journal, nullptr};
  QF_REQUIRE(fabric.recover().ok());
  const OwnerId owner = OwnerId::from_value(1);
  Provenance provenance{};
  provenance.publisher = PublisherId::from_value(1);
  provenance.node = NodeId::from_value(1);
  provenance.incarnation = Incarnation::from_value(1);
  provenance.epoch = fabric.epoch();
  provenance.sequence = Sequence::from_value(1);
  provenance.boot = BootId{1, 1};
  QF_REQUIRE(fabric.declare_resource("r0", owner, provenance).ok());

  const std::size_t before = journal.records().size();
  journal.set_sync_failure(true);
  provenance.sequence = Sequence::from_value(2);
  const auto refused = fabric.declare_class(ResourceId::from_value(1), "gold", 1, QosRef{}, owner, fabric.epoch(), provenance);
  QF_CHECK_CODE(refused, Code::not_durable);
  // The next successful sync would otherwise make the refused class durable.
  QF_CHECK_EQ(journal.records().size(), before);
}

QF_TEST(contract_storage, failed_write_does_not_hide_later_mutations) {
  const std::string path = journal_in("failed-write");
  {
    Fixture fixture{{}, path};
    (void)fixture.declare_queue("q-before");
    {
      const WriteBlocker blocker(path);
      QF_REQUIRE(blocker.active());
      const auto refused = fixture.fabric->declare_queue(
          fixture.context(), fixture.resource, "q-refused", 64, ClassBinding{fixture.class_id, fixture.class_generation},
          PoolRef{fixture.pool_id, fixture.pool_generation, 1u << 20}, Thresholds{1, 2, 3, 0, 0});
      QF_CHECK_CODE(refused, Code::not_durable);
    }
    (void)fixture.declare_queue("q-after");
  }
  Fixture restarted{{}, path, nullptr, false};
  QF_CHECK(restarted.fabric->find_queue(restarted.resource, "q-before").ok());
  QF_CHECK(!restarted.fabric->find_queue(restarted.resource, "q-refused").ok());
  QF_CHECK(restarted.fabric->find_queue(restarted.resource, "q-after").ok());
}

QF_TEST(contract_storage, full_journal_refuses_with_not_durable_and_no_attempt) {
  // The bound falls into different places of the last begin and commit pair.
  for (std::uint64_t extra = 0; extra < 8; ++extra) {
    const std::string path = journal_in("full-refusal");
    const JournalConfig config = bounded(path, 4096 + extra * 64);
    std::uint64_t accepted = 0;
    Code code = Code::ok;
    {
      Store store{config};
      QF_REQUIRE(store.fabric.recover().ok());
      store.bootstrap();
      while (code == Code::ok) {
        code = qftest::code_of(store.declare("q" + std::to_string(accepted)));
        accepted += code == Code::ok ? 1u : 0u;
      }
    }
    Store restarted{bounded(path, 1u << 20)};
    QF_REQUIRE(restarted.fabric.recover().ok());
    const RecoveryReport report = restarted.fabric.recovery_report();
    QF_CHECK_EQ(report.orphaned_begins, 0ull);
    QF_CHECK_EQ(report.queues_restored, accepted);
    QF_CHECK(code == Code::not_durable);
  }
}

QF_TEST(contract_storage, full_journal_still_restarts) {
  const std::string path = journal_in("full-restart");
  const JournalConfig config = bounded(path, 4096);
  std::uint64_t accepted = 0;
  {
    Store store{config};
    QF_REQUIRE(store.fabric.recover().ok());
    store.bootstrap();
    while (store.declare("q" + std::to_string(accepted)).ok()) {
      ++accepted;
    }
  }
  std::uint64_t epoch = 1;
  for (std::uint64_t life = 2; life < 16; ++life) {
    Store restarted{config, durable_config(), life};
    QF_CHECK_CODE(restarted.fabric.recover(), Code::ok);
    QF_CHECK_EQ(restarted.fabric.recovery_report().queues_restored, accepted);
    QF_CHECK(restarted.fabric.epoch().value() > epoch);
    epoch = restarted.fabric.epoch().value();
  }
}

QF_TEST(contract_storage, oversized_class_reference_is_refused) {
  const std::string path = journal_in("oversized");
  {
    Fixture fixture{{}, path};
    QosRef qos{};
    qos.group = std::string(200, 'g');
    const auto declared = fixture.fabric->declare_class(fixture.resource, "bulk", 1, qos, fixture.owner,
                                                        fixture.fabric->epoch(), fixture.provenance());
    // It does not fit into a record, so success would be lost by a restart.
    QF_CHECK(!declared.ok());
  }
  Fixture restarted{{}, path, nullptr, false};
  QF_CHECK_EQ(restarted.fabric->recovery_report().records_corrupt, 0ull);
}

// ---- damage -----------------------------------------------------------------

QF_TEST(contract_storage, mutations_after_a_torn_tail_survive) {
  const std::string path = journal_in("torn-then-work");
  {
    Fixture fixture{{}, path};
    (void)fixture.activate_queue("q-a");
    (void)fixture.activate_queue("q-b");
  }
  std::vector<std::uint8_t> data = read_bytes(path);
  data.resize(data.size() - 5);
  write_bytes(path, data);
  {
    Fixture restarted{{}, path, nullptr, false};
    QF_CHECK_EQ(restarted.fabric->recovery_report().records_truncated, 1ull);
    restarted.new_incarnation();
    (void)restarted.declare_queue("q-later");
  }
  Fixture again{{}, path, nullptr, false};
  QF_CHECK_EQ(again.fabric->recovery_report().records_truncated, 0ull);
  QF_CHECK(again.fabric->find_queue(again.resource, "q-later").ok());
}

QF_TEST(contract_storage, append_after_a_torn_tail_replaces_it) {
  const std::string path = journal_in("torn-append");
  const Bytes first(100, std::byte{1});
  const Bytes second(20, std::byte{2});
  {
    FileJournal journal{bounded(path, 1u << 20)};
    QF_REQUIRE(journal.open().ok());
    QF_REQUIRE(journal.append(JournalRecordType::noop, first).ok());
    QF_REQUIRE(journal.append(JournalRecordType::noop, first).ok());
    QF_REQUIRE(journal.sync().ok());
  }
  std::vector<std::uint8_t> data = read_bytes(path);
  data.resize(data.size() - 5);
  write_bytes(path, data);
  {
    FileJournal journal{bounded(path, 1u << 20)};
    QF_REQUIRE(journal.open().ok());
    QF_REQUIRE(journal.append(JournalRecordType::noop, second).ok());
    QF_REQUIRE(journal.sync().ok());
  }
  FileJournal journal{bounded(path, 1u << 20)};
  QF_CHECK_CODE(journal.open(), Code::ok);
  QF_REQUIRE_EQ(journal.records().size(), 2ull);
  QF_CHECK(journal.records()[1].payload == second);
}

QF_TEST(contract_storage, damaged_length_is_not_a_torn_tail) {
  const std::string path = journal_in("damaged-length");
  {
    Fixture fixture{{}, path};
    (void)fixture.activate_queue("q-a");
    (void)fixture.activate_queue("q-b");
  }
  std::vector<std::uint8_t> data = read_bytes(path);
  data[kHeader + 5] = static_cast<std::uint8_t>(data[kHeader + 5] ^ 0x40u);  // length of the first record
  write_bytes(path, data);
  {
    ManualClock clock{};
    FileJournal journal{bounded(path, 1u << 20)};
    Fabric fabric{durable_config(), clock, &journal, nullptr};
    QF_CHECK_CODE(fabric.recover(), Code::integrity_failure);
    QF_CHECK_EQ(fabric.recovery_report().records_corrupt, 1ull);
  }
  // The damaged store is left as it is.
  QF_CHECK(read_bytes(path) == data);
}

QF_TEST(contract_storage, refused_store_is_not_compacted_away) {
  const std::string path = journal_in("refused-compact");
  {
    Fixture fixture{{}, path};
    (void)fixture.activate_queue("q-a");
    (void)fixture.activate_queue("q-b");
  }
  std::vector<std::uint8_t> data = read_bytes(path);
  data[kHeader + kPrefix + 2] = static_cast<std::uint8_t>(data[kHeader + kPrefix + 2] ^ 0x5Au);
  write_bytes(path, data);
  {
    ManualClock clock{};
    FileJournal journal{bounded(path, 1u << 20)};
    Fabric fabric{durable_config(), clock, &journal, nullptr};
    QF_CHECK_CODE(fabric.recover(), Code::integrity_failure);
    QF_CHECK(!fabric.compact().ok());
  }
  QF_CHECK(read_bytes(path) == data);
}

QF_TEST(contract_storage, undecodable_record_is_refused) {
  const std::string path = journal_in("undecodable");
  {
    Fixture fixture{{}, path};
    (void)fixture.activate_queue("q-a");
  }
  append_raw_record(path, static_cast<std::uint16_t>(JournalRecordType::commit_mutation), {1, 2, 3, 4});
  ManualClock clock{};
  FileJournal journal{bounded(path, 1u << 20)};
  Fabric fabric{durable_config(), clock, &journal, nullptr};
  QF_CHECK_CODE(fabric.recover(), Code::integrity_failure);
  QF_CHECK(fabric.all_queues().empty());
}

QF_TEST(contract_storage, unknown_record_type_is_refused) {
  const std::string path = journal_in("unknown-type");
  {
    Fixture fixture{{}, path};
    (void)fixture.activate_queue("q-a");
  }
  append_raw_record(path, 77, {1, 2, 3, 4});
  ManualClock clock{};
  FileJournal journal{bounded(path, 1u << 20)};
  Fabric fabric{durable_config(), clock, &journal, nullptr};
  QF_CHECK_CODE(fabric.recover(), Code::unsupported);
}

QF_TEST(contract_storage, undefined_state_values_are_refused) {
  Fixture fixture{};
  const QueueId queue = fixture.activate_queue("q-a");
  auto record = fixture.fabric->queue_record(queue);
  QF_REQUIRE(record.ok());
  QF_CHECK(decode_queue_state(encode_queue_state(record.value())).ok());
  QueueRecord damaged = record.value();
  damaged.lifecycle = static_cast<Lifecycle>(9);
  QF_CHECK_CODE(decode_queue_state(encode_queue_state(damaged)), Code::malformed_input);
  damaged = record.value();
  damaged.applicability = static_cast<Applicability>(0x80);
  QF_CHECK_CODE(decode_queue_state(encode_queue_state(damaged)), Code::malformed_input);
}

QF_TEST(contract_storage, smaller_record_bound_does_not_cut_the_journal) {
  const std::string path = journal_in("record-bound");
  {
    Fixture fixture{{}, path};
    (void)fixture.activate_queue("q-a");
  }
  const std::vector<std::uint8_t> data = read_bytes(path);
  {
    ManualClock clock{};
    JournalConfig config = bounded(path, 1u << 20);
    config.max_record_bytes = 128;
    FileJournal journal{config};
    Fabric fabric{durable_config(), clock, &journal, nullptr};
    QF_CHECK_CODE(fabric.recover(), Code::integrity_failure);
  }
  QF_CHECK(read_bytes(path) == data);
}

// ---- restoring committed state ----------------------------------------------

QF_TEST(contract_storage, redeclared_class_keeps_its_queues) {
  const std::string path = journal_in("redeclared-class");
  QueueId queue{};
  {
    Fixture fixture{{}, path};
    queue = fixture.activate_queue("q-a");
    QF_REQUIRE(fixture.fabric
                   ->declare_class(fixture.resource, "gold", 9, QosRef{}, fixture.owner, fixture.fabric->epoch(),
                                   fixture.provenance())
                   .ok());
  }
  Fixture restarted{{}, path, nullptr, false};
  const auto record = restarted.fabric->queue_record(queue);
  QF_REQUIRE(record.ok());
  QF_CHECK(record.value().lifecycle == Lifecycle::active);
  QF_CHECK_EQ(record.value().def.cls.generation.value(), 1ull);
  QF_CHECK_EQ(restarted.class_generation.value(), 2ull);
  QF_CHECK_EQ(restarted.fabric->recovery_report().mutations_rejected, 0ull);
}

QF_TEST(contract_storage, withdrawn_grant_keeps_earlier_mutations) {
  const std::string path = journal_in("withdrawn-grant");
  QueueId queue{};
  {
    Fixture fixture{{}, path};
    auto& fabric = *fixture.fabric;
    QF_REQUIRE(fabric.grant_capabilities(fixture.resource, fixture.stranger, static_cast<std::uint32_t>(Capability::all),
                                         fixture.owner, fabric.epoch(), fixture.provenance())
                   .ok());
    MutationContext ctx = fixture.context();
    ctx.principal = fixture.stranger;
    const auto declared = fabric.declare_queue(ctx, fixture.resource, "q-granted", 64,
                                               ClassBinding{fixture.class_id, fixture.class_generation},
                                               PoolRef{fixture.pool_id, fixture.pool_generation, 1u << 20},
                                               Thresholds{1, 2, 3, 0, 0});
    QF_REQUIRE(declared.ok());
    queue = declared.value().queue;
    QF_REQUIRE(fabric.grant_capabilities(fixture.resource, fixture.stranger, 0, fixture.owner, fabric.epoch(),
                                         fixture.provenance())
                   .ok());
  }
  Fixture restarted{{}, path, nullptr, false};
  const auto record = restarted.fabric->queue_record(queue);
  QF_REQUIRE(record.ok());
  QF_CHECK(record.value().def.owner == restarted.stranger);
}

QF_TEST(contract_storage, quiesced_and_retired_queues_survive_restart) {
  const std::string path = journal_in("quiesced");
  QueueId quiesced{};
  QueueId retired{};
  {
    Fixture fixture{{}, path};
    quiesced = fixture.activate_queue("q-quiesced");
    retired = fixture.activate_queue("q-retired");
    quiesce(fixture, quiesced);
    quiesce(fixture, retired);
    QF_REQUIRE(fixture.fabric->retire_queue(fixture.context(), retired, fixture.generation_of(retired)).ok());
  }
  Fixture restarted{{}, path, nullptr, false};
  const auto first = restarted.fabric->queue_record(quiesced);
  const auto second = restarted.fabric->queue_record(retired);
  QF_REQUIRE(first.ok() && second.ok());
  QF_CHECK(second.value().lifecycle == Lifecycle::retired);
  QF_CHECK(first.value().lifecycle == Lifecycle::quiesced);
  QF_CHECK(!first.value().drain.evidence.revalidated);
  std::vector<std::string> violations;
  QF_CHECK_EQ(restarted.fabric->validate_invariants(violations), 0ull);
}

QF_TEST(contract_storage, quiesced_queue_survives_compaction_and_restart) {
  const std::string path = journal_in("quiesced-compact");
  QueueId queue{};
  {
    Fixture fixture{{}, path};
    queue = fixture.activate_queue("q-quiesced");
    quiesce(fixture, queue);
    QF_REQUIRE(fixture.fabric->compact().ok());
  }
  Fixture restarted{{}, path, nullptr, false};
  const auto record = restarted.fabric->queue_record(queue);
  QF_REQUIRE(record.ok());
  QF_CHECK(record.value().lifecycle == Lifecycle::quiesced);
  QF_CHECK(!record.value().drain.evidence.revalidated);
  QF_CHECK_EQ(restarted.fabric->recovery_report().queues_revalidated, 1ull);
  std::vector<std::string> violations;
  QF_CHECK_EQ(restarted.fabric->validate_invariants(violations), 0ull);
}

QF_TEST(contract_storage, open_drain_completes_after_compaction_and_restart) {
  const std::string path = journal_in("open-drain");
  QueueId queue{};
  {
    Fixture fixture{{}, path};
    // The first process has been up for an hour when the drain is requested.
    fixture.clock.set(3600ll * limits::kNanosPerSecond);
    queue = fixture.activate_queue("q-draining");
    QF_REQUIRE(fixture.fabric->request_drain(fixture.context(), queue, fixture.generation_of(queue)).ok());
    QF_REQUIRE(fixture.fabric->compact().ok());
  }
  // The clock of the second process starts at zero, as a steady clock does.
  Fixture restarted{{}, path, nullptr, false};
  restarted.new_incarnation();
  restarted.sequence = 1000;  // attempt identities of the first process stay taken
  const auto early = restarted.fabric->quiesce_queue(restarted.context(), queue, restarted.generation_of(queue));
  QF_CHECK_CODE(early, Code::stale_occupancy);
  // Complete evidence of the new process is evidence from after the request.
  quiesce(restarted, queue);
  const auto record = restarted.fabric->queue_record(queue);
  QF_REQUIRE(record.ok());
  QF_CHECK(record.value().lifecycle == Lifecycle::quiesced);
}

QF_TEST(contract_storage, restart_does_not_write_the_history_again) {
  const std::string path = journal_in("history");
  {
    Fixture fixture{{}, path};
    (void)fixture.activate_queue("q-a");
    (void)fixture.activate_queue("q-b");
  }
  const std::uint64_t before = std::filesystem::file_size(path);
  { Fixture restarted{{}, path, nullptr, false}; }
  // One epoch record: prefix, boot, epoch and incarnation.
  QF_CHECK_EQ(std::filesystem::file_size(path), before + kPrefix + 32);
}

QF_TEST(contract_storage, history_written_twice_by_an_earlier_build_loads) {
  // Earlier builds appended every replayed mutation again at each restart.
  const std::string path = journal_in("doubled-history");
  QueueId fenced{};
  QueueId unfenced{};
  {
    Fixture fixture{{}, path};
    fenced = fixture.activate_queue("q-fenced");
    unfenced = fixture.activate_queue("q-unfenced");
    // More mutations than the memo holds, so the copies are not recognised.
    for (int i = 0; i < 40; ++i) {
      for (const QueueId queue : {fenced, unfenced}) {
        QF_REQUIRE(fixture.fabric->fence_queue(fixture.context(), queue, fixture.generation_of(queue), "work").ok());
        QF_REQUIRE(fixture.fabric->unfence_queue(fixture.context(), queue, fixture.generation_of(queue)).ok());
      }
    }
    QF_REQUIRE(fixture.fabric->fence_queue(fixture.context(), fenced, fixture.generation_of(fenced), "final").ok());
  }
  {
    FileJournal journal{bounded(path, 1u << 20)};
    QF_REQUIRE(journal.open().ok());
    std::vector<JournalRecord> copies;
    for (const auto& record : journal.records()) {
      if (record.type == JournalRecordType::begin_attempt || record.type == JournalRecordType::commit_mutation) {
        copies.push_back(record);
      }
    }
    for (const auto& record : copies) {
      QF_REQUIRE(journal.append(record.type, record.payload).ok());
    }
    QF_REQUIRE(journal.sync().ok());
  }
  Fixture restarted{{}, path, nullptr, false};
  QF_CHECK_EQ(restarted.fabric->all_queues().size(), 2ull);
  const auto first = restarted.fabric->queue_record(fenced);
  const auto second = restarted.fabric->queue_record(unfenced);
  QF_REQUIRE(first.ok() && second.ok());
  QF_CHECK(first.value().lifecycle == Lifecycle::active && second.value().lifecycle == Lifecycle::active);
  QF_CHECK(first.value().fenced());
  QF_CHECK(!second.value().fenced());
}

QF_TEST(contract_storage, fence_keeps_its_epoch) {
  const std::string path = journal_in("fence-epoch");
  QueueId queue{};
  FenceState before{};
  {
    Fixture fixture{{}, path};
    queue = fixture.activate_queue("q-a");
    QF_REQUIRE(fixture.fabric->advance_epoch(fixture.owner, fixture.provenance()).ok());
    QF_REQUIRE(fixture.fabric->fence_queue(fixture.context(), queue, fixture.generation_of(queue), "maintenance").ok());
    before = fixture.fabric->queue_record(queue).value().fence;
  }
  Fixture restarted{{}, path, nullptr, false};
  const auto record = restarted.fabric->queue_record(queue);
  QF_REQUIRE(record.ok());
  QF_CHECK(record.value().fence.fenced);
  QF_CHECK_EQ(record.value().fence.token, before.token);
  QF_CHECK_EQ(record.value().fence.epoch.value(), before.epoch.value());
}

QF_TEST(contract_storage, fence_with_a_long_reason_survives_restart) {
  const std::string path = journal_in("long-reason");
  MutationRequest request{};
  {
    Fixture fixture{{}, path};
    const QueueId queue = fixture.activate_queue("q-a");
    request.kind = MutationKind::fence_queue;
    request.queue = queue;
    request.expected_generation = fixture.generation_of(queue);
    request.expected_epoch = fixture.fabric->epoch();
    request.principal = fixture.owner;
    request.provenance = fixture.provenance();
    request.attempt = AttemptId{request.provenance.publisher, request.provenance.sequence.value()};
    FencePayload payload{};
    payload.reason = std::string(limits::kMaxReasonChars + 20, 'r');
    request.payload = payload;
    QF_REQUIRE(fixture.fabric->apply(request).ok());
  }
  Fixture restarted{{}, path, nullptr, false};
  const auto record = restarted.fabric->queue_record(request.queue);
  QF_REQUIRE(record.ok());
  QF_CHECK(record.value().fenced());
  // The memo of the attempt came back with the digest of the whole request.
  const auto repeated = restarted.fabric->apply(request);
  QF_REQUIRE(repeated.ok());
  QF_CHECK(repeated.value().replayed);
}

QF_TEST(contract_storage, many_memos_load_again) {
  const std::string path = journal_in("many-memos");
  FabricConfig config = durable_config();
  config.limits.max_attempt_memo = 100;
  QueueId queue{};
  {
    Fixture fixture{config, path};
    queue = fixture.activate_queue("q-a");
    for (int i = 0; i < 90; ++i) {
      QF_REQUIRE(fixture.fabric->ingest_occupancy(fixture.context(), fixture.sample(queue, 5)).ok());
    }
    QF_REQUIRE(fixture.fabric->compact().ok());
  }
  Fixture restarted{config, path, nullptr, false};
  const auto record = restarted.fabric->queue_record(queue);
  QF_REQUIRE(record.ok());
  QF_CHECK_EQ(record.value().memo.size(), limits::kMaxAttemptMemoPerQueue);
}

QF_TEST(contract_storage, lower_limits_do_not_drop_committed_queues) {
  const std::string path = journal_in("lower-limits");
  {
    Fixture fixture{{}, path};
    (void)fixture.activate_queue("q-a");
    (void)fixture.activate_queue("q-b");
    (void)fixture.activate_queue("q-c");
  }
  FabricConfig config = durable_config();
  config.limits.max_queues_total = 1;
  Fixture restarted{config, path, nullptr, false};
  QF_CHECK_EQ(restarted.fabric->all_queues().size(), 3ull);
  // The limit holds again for new work.
  restarted.new_incarnation();
  const auto refused = restarted.fabric->declare_queue(
      restarted.context(), restarted.resource, "q-d", 64, ClassBinding{restarted.class_id, restarted.class_generation},
      PoolRef{restarted.pool_id, restarted.pool_generation, 1u << 20}, Thresholds{1, 2, 3, 0, 0});
  QF_CHECK_CODE(refused, Code::capacity_exceeded);
}

// ---- the file and its owners ------------------------------------------------

QF_TEST(contract_storage, second_fabric_on_one_journal_is_refused) {
  const std::string path = journal_in("two-owners");
  {
    Fixture fixture{{}, path};
    (void)fixture.declare_queue("q-a");
    {
      ManualClock clock{};
      FileJournal journal{bounded(path, 1u << 20)};
      Fabric second{durable_config(), clock, &journal, nullptr};
      QF_CHECK_CODE(second.recover(), Code::busy);
    }
    (void)fixture.declare_queue("q-b");
  }
  Fixture restarted{{}, path, nullptr, false};
  QF_CHECK(restarted.fabric->find_queue(restarted.resource, "q-b").ok());
}

QF_TEST(contract_storage, arithmetic_helpers_at_their_ends) {
  std::int64_t wide = 0;
  QF_CHECK(narrow_cast(std::int32_t{-5}, wide));
  QF_CHECK_EQ(wide, -5);
  std::int8_t narrow = 0;
  QF_CHECK(!narrow_cast(std::int32_t{200}, narrow));
  constexpr std::int64_t lowest = std::numeric_limits<std::int64_t>::min();
  QF_CHECK_EQ(saturating_sub_i64(-1, lowest), std::numeric_limits<std::int64_t>::max());
  QF_CHECK_EQ(saturating_sub_i64(lowest, lowest), 0);
}

#ifdef _WIN32
QF_TEST(contract_storage, journal_held_for_a_moment_is_not_emptied) {
  const std::string path = journal_in("held");
  {
    FileJournal journal{bounded(path, 1u << 20)};
    QF_REQUIRE(journal.open().ok());
    QF_REQUIRE(journal.append(JournalRecordType::noop, Bytes(64, std::byte{7})).ok());
    QF_REQUIRE(journal.sync().ok());
  }
  // A scanner that opens the file for itself alone, again and again.
  std::atomic<bool> stop{false};
  std::atomic<std::uint64_t> held{0};
  std::thread scanner([&] {
    const std::filesystem::path name(path);
    while (!stop.load()) {
      const HANDLE handle = ::CreateFileW(name.c_str(), GENERIC_READ, 0, nullptr, OPEN_EXISTING, 0, nullptr);
      if (handle != INVALID_HANDLE_VALUE) {
        ++held;
        ::CloseHandle(handle);
      }
    }
  });
  while (held.load() == 0) {
    std::this_thread::yield();
  }
  bool intact = true;
  for (int round = 0; round < 200 && intact; ++round) {
    FileJournal journal{bounded(path, 1u << 20)};
    if (journal.open().ok()) {
      intact = journal.records().size() == 1;
    }
  }
  stop.store(true);
  scanner.join();
  QF_CHECK(intact);
}

QF_TEST(contract_storage, journal_above_two_gib_is_measured) {
  const std::string path = journal_in("large");
  {
    FileJournal journal{bounded(path, 1u << 20)};
    QF_REQUIRE(journal.open().ok());
  }
  // A sparse file: 3 GiB long, but without data on the disk.
  const HANDLE handle =
      ::CreateFileW(std::filesystem::path(path).c_str(), GENERIC_READ | GENERIC_WRITE, 0, nullptr, OPEN_EXISTING, 0, nullptr);
  QF_REQUIRE(handle != INVALID_HANDLE_VALUE);
  DWORD returned = 0;
  LARGE_INTEGER size{};
  size.QuadPart = 3ll << 30;
  const bool enlarged = ::DeviceIoControl(handle, FSCTL_SET_SPARSE, nullptr, 0, nullptr, 0, &returned, nullptr) != 0 &&
                        ::SetFilePointerEx(handle, size, nullptr, FILE_BEGIN) != 0 && ::SetEndOfFile(handle) != 0;
  ::CloseHandle(handle);
  QF_REQUIRE(enlarged);
  FileJournal journal{bounded(path, 1u << 20)};
  // Its size is known, so it is refused for the bound and not as unreadable.
  QF_CHECK_CODE(journal.open(), Code::integrity_failure);
}

QF_TEST(contract_storage, failed_compaction_leaves_no_second_file) {
  const std::string path = journal_in("failed-compaction");
  Fixture fixture{{}, path};
  (void)fixture.activate_queue("q-a");
  {
    std::ifstream reader(path, std::ios::binary);
    QF_REQUIRE(reader.is_open());
    QF_CHECK(!fixture.fabric->compact().ok());
  }
  QF_CHECK(!std::filesystem::exists(path + ".tmp"));
  // The journal is still the live one.
  (void)fixture.declare_queue("q-b");
}
#endif
