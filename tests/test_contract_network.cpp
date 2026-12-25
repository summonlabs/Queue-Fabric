// Queue Fabric - vendor-neutral queue lifecycle and occupancy governance runtime.
// Copyright 2026 Summon Software Labs.
// SPDX-License-Identifier: Apache-2.0
//
// Frames, messages, coordinator sessions, the worker client, child processes
// and the two programs, each case for one documented promise.
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <mutex>
#include <string>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

#include "qf/coordinator.hpp"
#include "qf/frame.hpp"
#include "qf/hash.hpp"
#include "qf/process.hpp"
#include "qf/protocol.hpp"
#include "qf/transport.hpp"
#include "qf/worker.hpp"
#include "support/fixture.hpp"
#include "support/test_framework.hpp"

#if defined(_WIN32)
#ifndef NOMINMAX
#define NOMINMAX
#endif
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <windows.h>
#endif

using namespace qf;

namespace {

constexpr Nanos kSecond = 1000000000ll;

void pause_ms(int milliseconds) { std::this_thread::sleep_for(std::chrono::milliseconds(milliseconds)); }

/// Identity a worker presents in its hello and in everything it sends.
struct Identity {
  std::uint64_t node{5};
  std::uint64_t incarnation{1};
  BootId boot{7, 7};
  std::uint64_t publisher{81};
};

/// Coordinator inside the test, with one resource, class and pool.
struct Coordinator {
  ManualClock clock{100 * kSecond};
  CoordinatorServer server;
  OwnerId owner{OwnerId::from_value(0xAA01)};
  ResourceId resource{};
  ClassId class_id{};
  PoolId pool_id{};
  std::uint64_t sequence{0};

  explicit Coordinator(CoordinatorConfig config = {}, IEventSink* sink = nullptr)
      : server(std::move(config), clock, sink) {
    QF_REQUIRE(server.start().ok());
    Fabric& fabric = server.fabric();
    auto declared = fabric.declare_resource("fabric0", owner, provenance());
    QF_REQUIRE(declared.ok());
    resource = declared.value();
    auto cls = fabric.declare_class(resource, "gold", 7, QosRef{}, owner, fabric.epoch(), provenance());
    QF_REQUIRE(cls.ok());
    class_id = cls.value();
    auto pool = fabric.declare_pool(resource, "pool0", 1u << 20, owner, fabric.epoch(), provenance());
    QF_REQUIRE(pool.ok());
    pool_id = pool.value();
  }

  [[nodiscard]] Provenance provenance() {
    Provenance value{};
    value.publisher = PublisherId::from_value(0xCC03);
    value.node = NodeId::from_value(0xDD04);
    value.incarnation = Incarnation::from_value(1);
    value.epoch = server.fabric().epoch();
    value.sequence = Sequence::from_value(++sequence);
    value.boot = BootId{0x1234, 0x5678};
    return value;
  }

  QueueId queue(const std::string& name) {
    MutationContext context{};
    context.principal = owner;
    context.provenance = provenance();
    context.epoch = server.fabric().epoch();
    auto outcome = server.fabric().declare_queue(
        context, resource, name, 64, ClassBinding{class_id, Generation::from_value(1)},
        PoolRef{pool_id, Generation::from_value(1), 1u << 20}, Thresholds{1024, 4096, 8192, 4096, 0});
    QF_REQUIRE(outcome.ok());
    return outcome.value().queue;
  }

  [[nodiscard]] OccupancyState occupancy(QueueId id) const {
    const auto record = server.fabric().queue_record(id);
    QF_REQUIRE(record.ok());
    return record.value().occupancy;
  }

  /// A declaration in the name of a worker.
  [[nodiscard]] MutationRequest declaration(const Identity& who, std::uint64_t counter, const std::string& name) const {
    MutationRequest request{};
    request.kind = MutationKind::declare_queue;
    request.attempt = AttemptId{PublisherId::from_value(who.publisher), counter};
    request.expected_epoch = server.fabric().epoch();
    request.principal = owner;
    request.provenance.publisher = PublisherId::from_value(who.publisher);
    request.provenance.node = NodeId::from_value(who.node);
    request.provenance.incarnation = Incarnation::from_value(who.incarnation);
    request.provenance.epoch = server.fabric().epoch();
    request.provenance.sequence = Sequence::from_value(counter);
    request.provenance.boot = who.boot;
    DeclareQueuePayload payload{};
    payload.resource = resource;
    payload.name = name;
    payload.depth = 64;
    payload.cls = ClassBinding{class_id, Generation::from_value(1)};
    payload.pool = PoolRef{pool_id, Generation::from_value(1), 1u << 20};
    payload.thresholds = Thresholds{1024, 4096, 8192, 4096, 0};
    request.payload = std::move(payload);
    return request;
  }

  [[nodiscard]] OccupancySample sample(const Identity& who, std::uint64_t counter, QueueId id,
                                       std::uint64_t bytes = 100) const {
    OccupancySample value{};
    value.queue = id;
    value.queue_generation = Generation::from_value(1);
    value.bytes = bytes;
    value.packets = 1;
    value.epoch = server.fabric().epoch();
    value.sequence = Sequence::from_value(counter);
    value.observed_at = clock.now_nanos();
    value.provenance.publisher = PublisherId::from_value(who.publisher);
    value.provenance.node = NodeId::from_value(who.node);
    value.provenance.incarnation = Incarnation::from_value(who.incarnation);
    value.provenance.epoch = value.epoch;
    value.provenance.sequence = value.sequence;
    value.provenance.boot = who.boot;
    return value;
  }
};

/// A peer that speaks frames itself, so that it can misbehave.
struct Peer {
  TcpTransport transport{};
  FrameDecoder decoder{};
  std::uint32_t sequence{0};

  explicit Peer(std::uint16_t port) {
    auto connected = TcpTransport::connect("127.0.0.1", port);
    QF_REQUIRE(connected.ok());
    transport = std::move(connected.value());
  }
  explicit Peer(TcpTransport accepted) : transport(std::move(accepted)) {}

  [[nodiscard]] Bytes encode(Message message) {
    message.sequence = ++sequence;
    Frame frame{};
    frame.type = static_cast<std::uint16_t>(message.type);
    frame.sequence = message.sequence;
    frame.payload = encode_message(message);
    QF_REQUIRE(!frame.payload.empty());
    return encode_frame(frame);
  }
  Status send(const Message& message) { return transport.send(encode(message)); }

  Status hello(const Identity& who, Epoch epoch, Role role = Role::worker) {
    Message message{};
    message.type = MessageType::hello;
    message.hello.role = role;
    message.hello.node = NodeId::from_value(who.node);
    message.hello.incarnation = Incarnation::from_value(who.incarnation);
    message.hello.boot = who.boot;
    message.hello.epoch = epoch;
    message.hello.name = "peer";
    return send(message);
  }
  Status publish(std::vector<OccupancySample> samples) {
    Message message{};
    message.type = MessageType::occupancy_batch;
    message.occupancy.samples = std::move(samples);
    return send(message);
  }
  Status mutate(const MutationRequest& request) {
    Message message{};
    message.type = MessageType::mutation;
    message.mutation = request;
    return send(message);
  }
  Status ask_statistics() {
    Message message{};
    message.type = MessageType::stats_request;
    return send(message);
  }

  /// Next message from the coordinator, which is served meanwhile. A message of
  /// type none means that nothing came.
  Message next(CoordinatorServer& server) {
    std::vector<std::byte> buffer(64u * 1024u);
    for (int round = 0; round < 1500; ++round) {
      auto frame = decoder.next();
      if (frame.ok()) {
        auto decoded = decode_message(frame.value().payload);
        QF_REQUIRE(decoded.ok());
        return decoded.value();
      }
      server.run_once(0);
      if (!transport.readable(2)) {
        continue;
      }
      auto received = transport.receive(buffer);
      if (!received.ok() || received.value() == 0) {
        break;
      }
      QF_REQUIRE(decoder.push(std::span<const std::byte>(buffer.data(), received.value())).ok());
    }
    return Message{};
  }
  /// Everything sent before this call has been handled when it returns.
  CoordinatorStats statistics(CoordinatorServer& server) {
    QF_REQUIRE(ask_statistics().ok());
    for (;;) {
      const Message message = next(server);
      QF_REQUIRE(message.type != MessageType::none);
      if (message.type == MessageType::stats_response) {
        return message.stats;
      }
    }
  }
  void admit(CoordinatorServer& server, const Identity& who, Role role = Role::worker) {
    QF_REQUIRE(hello(who, server.fabric().epoch(), role).ok());
    const Message ack = next(server);
    QF_REQUIRE(ack.type == MessageType::hello_ack);
    QF_REQUIRE(ack.hello_ack.accepted);
  }
};

/// Serves until the number of connections is reached. False when it never is.
bool serve_until(CoordinatorServer& server, std::size_t connections) {
  for (int round = 0; round < 1500; ++round) {
    server.run_once(0);
    if (server.active_connections() == connections) {
      return true;
    }
    pause_ms(2);
  }
  return false;
}

/// Runs the coordinator beside a client that waits for its answers.
class Service {
 public:
  explicit Service(CoordinatorServer& server)
      : server_(server), thread_([this] {
          for (;;) {
            {
              std::lock_guard<std::mutex> lock(mutex_);
              if (done_ || !server_.run_once(0).ok()) {
                return;
              }
            }
            pause_ms(1);
          }
        }) {}
  Service(const Service&) = delete;
  Service& operator=(const Service&) = delete;
  ~Service() {
    {
      std::lock_guard<std::mutex> lock(mutex_);
      done_ = true;
    }
    thread_.join();
  }
  void between_cycles(const std::function<void()>& work) {
    std::lock_guard<std::mutex> lock(mutex_);
    work();
  }

 private:
  CoordinatorServer& server_;
  std::mutex mutex_{};
  bool done_{false};
  std::thread thread_;
};

WorkerConfig client_config(std::uint16_t port, const Identity& who, Epoch epoch) {
  WorkerConfig config{};
  config.port = port;
  config.node = NodeId::from_value(who.node);
  config.incarnation = Incarnation::from_value(who.incarnation);
  config.boot = who.boot;
  config.epoch = epoch;
  config.name = "client";
  return config;
}

int exit_code_of(const std::vector<std::string>& command) {
  auto child = ChildProcess::spawn(command);
  QF_REQUIRE(child.ok());
  const auto code = child.value().wait();
  QF_REQUIRE(code.ok());
  return code.value();
}

}  // namespace

// ---- frames and messages ----------------------------------------------------

QF_TEST(contract_network, frames_with_undefined_flags_are_refused) {
  // The same frame with a flag and with a correct checksum over it.
  Frame frame{};
  frame.type = 3;
  frame.sequence = 1;
  Bytes encoded = encode_frame(frame);
  encoded[8] = std::byte{1};
  const std::uint32_t crc = crc32c(encoded.data(), 20);
  for (std::size_t index = 0; index < 4; ++index) {
    encoded[20 + index] = static_cast<std::byte>((crc >> (8 * index)) & 0xFFu);
  }
  FrameDecoder decoder{};
  QF_REQUIRE(decoder.push(encoded).ok());
  QF_CHECK_CODE(decoder.next(), Code::malformed_input);
}

QF_TEST(contract_network, decoder_counts_the_bytes_of_the_last_frame) {
  Frame frame{};
  frame.type = 3;
  frame.payload = Bytes(10);
  const Bytes encoded = encode_frame(frame);
  FrameDecoder decoder{};
  QF_REQUIRE(decoder.push(encoded).ok());
  QF_REQUIRE(decoder.next().ok());
  QF_CHECK_EQ(decoder.bytes_consumed(), encoded.size());
}

QF_TEST(contract_network, reasons_up_to_the_message_bound_are_transmitted) {
  const std::string reason(limits::kMaxMessageChars, 'r');
  Message response{};
  response.type = MessageType::mutation_response;
  response.mutation_response.code = Code::not_durable;
  response.mutation_response.message = reason;
  auto decoded = decode_message(encode_message(response));
  QF_REQUIRE(decoded.ok());
  QF_CHECK_EQ(decoded.value().mutation_response.message, reason);

  Message shutdown{};
  shutdown.type = MessageType::shutdown;
  shutdown.text = reason;
  QF_CHECK(!encode_message(shutdown).empty());
}

QF_TEST(contract_network, undefined_codes_and_flags_are_refused) {
  Message ack{};
  ack.type = MessageType::hello_ack;
  ack.hello_ack.accepted = true;
  const Bytes encoded = encode_message(ack);
  Bytes flag = encoded;
  flag[6] = std::byte{2};
  QF_CHECK_CODE(decode_message(flag), Code::malformed_input);
  Bytes code = encoded;
  code[7] = std::byte{0xFF};
  QF_CHECK_CODE(decode_message(code), Code::malformed_input);
}

QF_TEST(contract_network, a_frame_and_its_message_carry_one_sequence) {
  Coordinator coordinator{};
  Peer peer{coordinator.server.port()};
  peer.admit(coordinator.server, Identity{});
  Message request{};
  request.type = MessageType::stats_request;
  request.sequence = 9;
  Frame frame{};
  frame.type = static_cast<std::uint16_t>(request.type);
  frame.sequence = 10;
  frame.payload = encode_message(request);
  QF_REQUIRE(peer.transport.send(encode_frame(frame)).ok());
  const Message answer = peer.next(coordinator.server);
  QF_REQUIRE(answer.type == MessageType::error_message);
  QF_CHECK(answer.error.code == Code::malformed_input);
}

QF_TEST(contract_network, the_network_starts_again_after_a_shutdown) {
  network_shutdown();
  QF_REQUIRE(network_init().ok());
  QF_CHECK(TcpListener::bind("127.0.0.1", 0, 8).ok());
}

// ---- service loop -----------------------------------------------------------

QF_TEST(contract_network, frames_that_already_arrived_are_served_without_new_input) {
  Coordinator coordinator{};
  Peer peer{coordinator.server.port()};
  peer.admit(coordinator.server, Identity{});
  // One write with more frames than one cycle serves; the last one is a request.
  Bytes burst;
  for (int index = 0; index < 1200; ++index) {
    Message heartbeat{};
    heartbeat.type = MessageType::heartbeat;
    const Bytes encoded = peer.encode(heartbeat);
    burst.insert(burst.end(), encoded.begin(), encoded.end());
  }
  Message request{};
  request.type = MessageType::stats_request;
  const Bytes encoded = peer.encode(request);
  burst.insert(burst.end(), encoded.begin(), encoded.end());
  QF_REQUIRE(peer.transport.send(burst).ok());
  QF_CHECK(peer.next(coordinator.server).type == MessageType::stats_response);
}

QF_TEST(contract_network, a_peer_that_never_reads_does_not_stop_the_others) {
  Coordinator coordinator{};
  CoordinatorServer& server = coordinator.server;
  const QueueId queue = coordinator.queue("q0");
  Identity who{};
  Peer silent{server.port()};
  silent.admit(server, who);
  QF_REQUIRE(silent.publish({coordinator.sample(who, 1, queue)}).ok());
  silent.statistics(server);

  Bytes requests;
  for (int index = 0; index < 512; ++index) {
    Message request{};
    request.type = MessageType::stats_request;
    const Bytes encoded = silent.encode(request);
    requests.insert(requests.end(), encoded.begin(), encoded.end());
  }
  // Ask until the coordinator takes no more requests, and never read an answer.
  std::uint64_t served = 0;
  int idle = 0;
  for (int round = 0; round < 5000 && idle < 25; ++round) {
    if (idle == 0) {
      QF_REQUIRE(silent.transport.send(requests).ok());
    } else {
      pause_ms(2);
    }
    QF_REQUIRE(server.run_once(0).ok());
    const std::uint64_t now = server.stats().frames_received;
    idle = now == served ? idle + 1 : 0;
    served = now;
  }
  QF_CHECK_EQ(idle, 25);

  Identity other{};
  other.node = 6;
  other.publisher = 97;
  Peer healthy{server.port()};
  healthy.admit(server, other);
  QF_CHECK_EQ(healthy.statistics(server).workers, 2ull);

  // The silent reader reaches the deadline, the healthy worker does not.
  coordinator.clock.advance(4 * kSecond);
  healthy.statistics(server);
  coordinator.clock.advance(4 * kSecond);
  healthy.statistics(server);
  QF_CHECK_EQ(healthy.statistics(server).workers, 1ull);
  QF_CHECK(coordinator.occupancy(queue).freshness == Freshness::stale_backend);
}

QF_TEST(contract_network, a_connection_without_hello_does_not_keep_its_place) {
  Coordinator coordinator{};
  Peer mute{coordinator.server.port()};
  QF_REQUIRE(serve_until(coordinator.server, 1));
  coordinator.clock.advance(6 * kSecond);
  coordinator.server.run_once(0);
  QF_CHECK_EQ(coordinator.server.active_connections(), 0ull);
}

QF_TEST(contract_network, a_connection_above_the_limit_hears_the_refusal) {
  CoordinatorConfig config{};
  config.max_connections = 1;
  Coordinator coordinator{config};
  Peer first{coordinator.server.port()};
  first.admit(coordinator.server, Identity{});
  Identity other{};
  other.node = 6;
  Peer second{coordinator.server.port()};
  QF_REQUIRE(second.hello(other, coordinator.server.fabric().epoch()).ok());
  const Message answer = second.next(coordinator.server);
  QF_REQUIRE(answer.type == MessageType::hello_ack);
  QF_CHECK(!answer.hello_ack.accepted);
  QF_CHECK(answer.hello_ack.code == Code::capacity_exceeded);
}

QF_TEST(contract_network, a_worker_that_is_still_sending_a_batch_is_not_lost) {
  Coordinator coordinator{};
  CoordinatorServer& server = coordinator.server;
  const QueueId queue = coordinator.queue("q0");
  Identity who{};
  Peer peer{server.port()};
  peer.admit(server, who);
  std::vector<OccupancySample> samples;
  for (std::uint64_t index = 1; index <= 30; ++index) {
    samples.push_back(coordinator.sample(who, index, queue));
  }
  Message batch{};
  batch.type = MessageType::occupancy_batch;
  batch.occupancy.samples = samples;
  const Bytes encoded = peer.encode(batch);
  const std::size_t part = encoded.size() / 3;
  for (std::size_t index = 0; index < 3; ++index) {
    coordinator.clock.advance(4 * kSecond);
    const std::size_t begin = index * part;
    const std::size_t end = index == 2 ? encoded.size() : begin + part;
    QF_REQUIRE(peer.transport.send(std::span<const std::byte>(encoded).subspan(begin, end - begin)).ok());
    for (int round = 0; round < 500; ++round) {
      server.run_once(0);
      const auto sessions = server.sessions();
      QF_REQUIRE_EQ(sessions.size(), 1ull);
      if (sessions.front().last_activity == coordinator.clock.now_nanos()) {
        break;
      }
      pause_ms(1);
    }
  }
  QF_CHECK_EQ(peer.statistics(server).workers, 1ull);
}

QF_TEST(contract_network, a_clock_that_goes_back_does_not_hide_a_silent_worker) {
  Coordinator coordinator{};
  Peer peer{coordinator.server.port()};
  peer.admit(coordinator.server, Identity{});
  coordinator.clock.set(kSecond);
  coordinator.server.run_once(0);
  QF_CHECK_EQ(coordinator.server.active_connections(), 1ull);
  coordinator.clock.advance(6 * kSecond);
  coordinator.server.run_once(0);
  QF_CHECK_EQ(coordinator.server.active_connections(), 0ull);
}

// ---- admission and evidence -------------------------------------------------

QF_TEST(contract_network, a_newer_incarnation_fences_the_older_session) {
  Coordinator coordinator{};
  CoordinatorServer& server = coordinator.server;
  const QueueId queue = coordinator.queue("q0");
  Identity older{};
  Identity newer{};
  newer.incarnation = 2;
  newer.boot = BootId{8, 8};
  Peer first{server.port()};
  first.admit(server, older);
  first.statistics(server);
  Peer second{server.port()};
  second.admit(server, newer);
  // The older life may not publish any more.
  static_cast<void>(first.publish({coordinator.sample(older, 1, queue)}));
  for (int round = 0; round < 20; ++round) {
    second.statistics(server);
    pause_ms(1);
  }
  QF_CHECK(!coordinator.occupancy(queue).present);
}

QF_TEST(contract_network, the_late_end_of_an_older_session_spares_the_newer_one) {
  Coordinator coordinator{};
  CoordinatorServer& server = coordinator.server;
  const QueueId queue = coordinator.queue("q0");
  Identity older{};
  Identity newer{};
  newer.incarnation = 2;
  newer.boot = BootId{8, 8};
  Peer first{server.port()};
  first.admit(server, older);
  QF_REQUIRE(first.publish({coordinator.sample(older, 1, queue)}).ok());
  first.statistics(server);
  Peer second{server.port()};
  second.admit(server, newer);
  QF_REQUIRE(second.publish({coordinator.sample(newer, 2, queue)}).ok());
  second.statistics(server);
  first.transport.close();
  QF_REQUIRE(serve_until(server, 1));
  QF_CHECK(coordinator.occupancy(queue).freshness == Freshness::fresh);
}

QF_TEST(contract_network, an_older_incarnation_stays_fenced_after_the_newer_one_left) {
  Coordinator coordinator{};
  Identity newer{};
  newer.incarnation = 5;
  {
    Peer peer{coordinator.server.port()};
    peer.admit(coordinator.server, newer);
  }
  QF_REQUIRE(serve_until(coordinator.server, 0));
  Identity older{};
  older.incarnation = 4;
  Peer late{coordinator.server.port()};
  QF_REQUIRE(late.hello(older, coordinator.server.fabric().epoch()).ok());
  const Message answer = late.next(coordinator.server);
  QF_REQUIRE(answer.type == MessageType::hello_ack);
  QF_CHECK(!answer.hello_ack.accepted);
  QF_CHECK(answer.hello_ack.code == Code::stale_incarnation);
}

QF_TEST(contract_network, one_incarnation_belongs_to_one_boot) {
  Coordinator coordinator{};
  Peer first{coordinator.server.port()};
  first.admit(coordinator.server, Identity{});
  Identity twin{};
  twin.boot = BootId{9, 9};
  Peer second{coordinator.server.port()};
  QF_REQUIRE(second.hello(twin, coordinator.server.fabric().epoch()).ok());
  const Message answer = second.next(coordinator.server);
  QF_REQUIRE(answer.type == MessageType::hello_ack);
  QF_CHECK(!answer.hello_ack.accepted);
}

QF_TEST(contract_network, a_second_hello_does_not_change_the_identity) {
  Coordinator coordinator{};
  Peer peer{coordinator.server.port()};
  peer.admit(coordinator.server, Identity{});
  Identity other{};
  other.node = 6;
  QF_REQUIRE(peer.hello(other, coordinator.server.fabric().epoch()).ok());
  QF_CHECK(peer.next(coordinator.server).type == MessageType::error_message);
  const auto sessions = coordinator.server.sessions();
  QF_REQUIRE_EQ(sessions.size(), 1ull);
  QF_CHECK_EQ(sessions.front().node.value(), 5ull);
}

QF_TEST(contract_network, work_in_the_name_of_another_node_is_refused) {
  Coordinator coordinator{};
  CoordinatorServer& server = coordinator.server;
  const QueueId queue = coordinator.queue("q0");
  Peer peer{server.port()};
  peer.admit(server, Identity{});
  Identity foreign{};
  foreign.node = 6;
  foreign.incarnation = 9;
  foreign.publisher = 97;
  QF_REQUIRE(peer.publish({coordinator.sample(foreign, 1, queue)}).ok());
  QF_CHECK_EQ(peer.statistics(server).occupancy_rejected, 1ull);
  QF_CHECK(!coordinator.occupancy(queue).present);

  QF_REQUIRE(peer.mutate(coordinator.declaration(foreign, 2, "foreign")).ok());
  const Message answer = peer.next(server);
  QF_REQUIRE(answer.type == MessageType::mutation_response);
  QF_CHECK(answer.mutation_response.code == Code::authority_denied);
  QF_CHECK(!server.fabric().find_queue(coordinator.resource, "foreign").ok());
}

QF_TEST(contract_network, a_monitor_is_a_read_only_client) {
  Coordinator coordinator{};
  CoordinatorServer& server = coordinator.server;
  const QueueId queue = coordinator.queue("q0");
  Identity who{};
  Peer monitor{server.port()};
  // Without an epoch only a monitor is admitted.
  QF_REQUIRE(monitor.hello(who, Epoch{}, Role::monitor).ok());
  QF_REQUIRE(monitor.next(server).hello_ack.accepted);
  QF_REQUIRE(monitor.publish({coordinator.sample(who, 1, queue)}).ok());
  QF_CHECK_EQ(monitor.statistics(server).occupancy_accepted, 0ull);
  QF_CHECK(!coordinator.occupancy(queue).present);
  QF_REQUIRE(monitor.mutate(coordinator.declaration(who, 2, "written")).ok());
  const Message answer = monitor.next(server);
  QF_REQUIRE(answer.type == MessageType::mutation_response);
  QF_CHECK(answer.mutation_response.code == Code::authority_denied);
}

QF_TEST(contract_network, the_loss_of_a_worker_keeps_the_evidence_of_another) {
  Coordinator coordinator{};
  CoordinatorServer& server = coordinator.server;
  Identity operating{};
  Identity publishing{};
  publishing.node = 6;
  publishing.publisher = 97;
  Peer first{server.port()};
  first.admit(server, operating);
  QF_REQUIRE(first.mutate(coordinator.declaration(operating, 1, "shared")).ok());
  const Message declared = first.next(server);
  QF_REQUIRE(declared.mutation_response.code == Code::ok);
  const QueueId queue = declared.mutation_response.queue;
  QF_REQUIRE(first.publish({coordinator.sample(operating, 2, queue)}).ok());
  first.statistics(server);

  Peer second{server.port()};
  second.admit(server, publishing);
  QF_REQUIRE(second.publish({coordinator.sample(publishing, 1, queue)}).ok());
  second.statistics(server);
  first.transport.close();
  QF_REQUIRE(serve_until(server, 1));
  QF_CHECK(coordinator.occupancy(queue).freshness == Freshness::fresh);
  second.transport.close();
  QF_REQUIRE(serve_until(server, 0));
  QF_CHECK(coordinator.occupancy(queue).freshness == Freshness::stale_backend);
}

QF_TEST(contract_network, the_loss_of_a_worker_reaches_every_queue_it_published) {
  Coordinator coordinator{};
  CoordinatorServer& server = coordinator.server;
  Identity who{};
  Peer peer{server.port()};
  peer.admit(server, who);
  std::vector<QueueId> queues;
  std::vector<OccupancySample> samples;
  for (std::uint64_t index = 1; index <= limits::kMaxSubscribeQueues + 8; ++index) {
    queues.push_back(coordinator.queue("q" + std::to_string(index)));
    samples.push_back(coordinator.sample(who, index, queues.back()));
    if (samples.size() == 512) {
      QF_REQUIRE(peer.publish(std::exchange(samples, {})).ok());
      peer.statistics(server);
    }
  }
  QF_REQUIRE(peer.publish(samples).ok());
  QF_REQUIRE_EQ(peer.statistics(server).occupancy_accepted, queues.size());
  peer.transport.close();
  QF_REQUIRE(serve_until(server, 0));
  std::size_t trusted = 0;
  for (const QueueId queue : queues) {
    trusted += coordinator.occupancy(queue).freshness == Freshness::fresh ? 1u : 0u;
  }
  QF_CHECK_EQ(trusted, 0ull);
}

QF_TEST(contract_network, a_stop_from_an_event_sink_ends_after_the_cycle) {
  struct StoppingSink final : IEventSink {
    CoordinatorServer* server{nullptr};
    void on_event(const Event& event) override {
      if (server != nullptr && event.kind == EventKind::queue_declared) {
        server->stop();
      }
    }
  };
  StoppingSink sink{};
  Coordinator coordinator{CoordinatorConfig{}, &sink};
  CoordinatorServer& server = coordinator.server;
  const QueueId queue = coordinator.queue("q0");
  Identity who{};
  Peer peer{server.port()};
  peer.admit(server, who);
  QF_REQUIRE(peer.publish({coordinator.sample(who, 1, queue)}).ok());
  peer.statistics(server);
  sink.server = &server;
  // The committed declaration is acknowledged before the connection ends.
  QF_REQUIRE(peer.mutate(coordinator.declaration(who, 2, "last")).ok());
  const Message answer = peer.next(server);
  sink.server = nullptr;
  QF_REQUIRE(answer.type == MessageType::mutation_response);
  QF_CHECK(answer.mutation_response.code == Code::ok);
  QF_CHECK_EQ(server.active_connections(), 0ull);
  QF_CHECK(coordinator.occupancy(queue).freshness == Freshness::stale_backend);
}

QF_TEST(contract_network, statistics_count_overflows_and_replays) {
  Coordinator coordinator{};
  CoordinatorServer& server = coordinator.server;
  const QueueId queue = coordinator.queue("q0");
  Identity who{};
  Peer peer{server.port()};
  peer.admit(server, who);
  QF_REQUIRE(peer.publish({coordinator.sample(who, 1, queue, 9000)}).ok());
  QF_CHECK_EQ(peer.statistics(server).occupancy_overflow, 1ull);
  const MutationRequest request = coordinator.declaration(who, 2, "twice");
  for (int index = 0; index < 2; ++index) {
    QF_REQUIRE(peer.mutate(request).ok());
    QF_REQUIRE(peer.next(server).mutation_response.code == Code::ok);
  }
  const CoordinatorStats stats = peer.statistics(server);
  QF_CHECK_EQ(stats.mutations_applied, 1ull);
  QF_CHECK_EQ(stats.mutations_replayed, 1ull);
}

// ---- epoch ------------------------------------------------------------------

QF_TEST(contract_network, the_epoch_advances_before_any_occupancy) {
  Coordinator coordinator{};
  const Epoch before = coordinator.server.fabric().epoch();
  auto advanced = coordinator.server.advance_epoch();
  QF_REQUIRE(advanced.ok());
  QF_CHECK_EQ(advanced.value().value(), before.value() + 1);
}

QF_TEST(contract_network, a_start_that_fails_keeps_the_durable_epoch) {
  const std::string directory = qftest::scratch_directory("failed-start");
  ManualClock clock{};
  CoordinatorConfig config{};
  config.journal_path = directory + "/fabric.qfjournal";
  Epoch first{};
  {
    CoordinatorServer server{config, clock};
    QF_REQUIRE(server.start().ok());
    first = server.fabric().epoch();
  }
  {
    auto taken = TcpListener::bind("127.0.0.1", 0, 1);
    QF_REQUIRE(taken.ok());
    CoordinatorConfig blocked = config;
    blocked.port = taken.value().port();
    CoordinatorServer server{blocked, clock};
    QF_REQUIRE(!server.start().ok());
  }
  CoordinatorServer server{config, clock};
  QF_REQUIRE(server.start().ok());
  QF_CHECK_EQ(server.fabric().epoch().value(), first.value() + 1);
}

// ---- worker client ----------------------------------------------------------

QF_TEST(contract_network, the_client_follows_an_advanced_epoch) {
  Coordinator coordinator{};
  const QueueId queue = coordinator.queue("q0");
  Identity who{};
  WorkerClient client{client_config(coordinator.server.port(), who, coordinator.server.fabric().epoch()),
                      coordinator.clock};
  Service service{coordinator.server};
  QF_REQUIRE(client.connect().ok());
  auto ack = client.handshake();
  QF_REQUIRE(ack.ok());
  QF_REQUIRE(ack.value().accepted);
  QF_REQUIRE(client.publish({coordinator.sample(who, 1, queue)}).ok());
  QF_REQUIRE(client.request_stats().ok());
  Epoch advanced{};
  service.between_cycles([&] {
    auto next = coordinator.server.advance_epoch();
    if (next.ok()) {
      advanced = next.value();
    }
  });
  QF_REQUIRE(advanced.valid());
  for (int round = 0; round < 500 && client.epoch_notices() == 0; ++round) {
    QF_REQUIRE(client.poll().ok());
    pause_ms(2);
  }
  QF_CHECK_EQ(client.epoch_notices(), 1ull);
  QF_CHECK_EQ(client.coordinator_epoch().value(), advanced.value());
  QF_REQUIRE(client.send_heartbeat().ok());
  auto stats = client.request_stats();
  QF_REQUIRE(stats.ok());
  QF_CHECK_EQ(stats.value().stale_epoch_rejections, 0ull);
}

QF_TEST(contract_network, an_error_for_a_heartbeat_does_not_answer_a_mutation) {
  Coordinator coordinator{};
  Identity who{};
  WorkerClient client{client_config(coordinator.server.port(), who, coordinator.server.fabric().epoch()),
                      coordinator.clock};
  Service service{coordinator.server};
  QF_REQUIRE(client.connect().ok());
  QF_REQUIRE(client.handshake().ok());
  // The epoch advances without a notice, so the next heartbeat is refused.
  std::vector<MutationRequest> requests;
  service.between_cycles([&] {
    Fabric& fabric = coordinator.server.fabric();
    if (fabric.advance_epoch(coordinator.owner, coordinator.provenance()).ok()) {
      requests.push_back(coordinator.declaration(who, 1, "first"));
      requests.push_back(coordinator.declaration(who, 2, "second"));
    }
  });
  QF_REQUIRE_EQ(requests.size(), 2ull);
  QF_REQUIRE(client.send_heartbeat().ok());
  for (const auto& request : requests) {
    auto response = client.send_mutation(request);
    QF_REQUIRE(response.ok());
    QF_CHECK_EQ(response.value().attempt, request.attempt);
    QF_CHECK(response.value().code == Code::ok);
  }
}

namespace {

/// A client that was admitted by a listener the test plays itself.
struct PlayedCoordinator {
  ManualClock clock{};
  TcpListener listener{};
  WorkerClient client;
  Peer peer;

  static TcpListener listen() {
    auto bound = TcpListener::bind("127.0.0.1", 0, 4);
    QF_REQUIRE(bound.ok());
    return std::move(bound.value());
  }
  static TcpTransport take(TcpListener& from, WorkerClient& connecting) {
    QF_REQUIRE(connecting.connect().ok());
    auto accepted = from.accept(10000);
    QF_REQUIRE(accepted.ok());
    return std::move(accepted.value());
  }
  PlayedCoordinator()
      : listener(listen()), client(client_config(listener.port(), Identity{}, Epoch::from_value(1)), clock),
        peer(take(listener, client)) {
    Message ack{};
    ack.type = MessageType::hello_ack;
    ack.hello_ack.accepted = true;
    ack.hello_ack.coordinator_epoch = Epoch::from_value(1);
    QF_REQUIRE(peer.send(ack).ok());
    QF_REQUIRE(client.handshake().ok());
    QF_REQUIRE(client.admitted());
  }
  [[nodiscard]] static MutationRequest request() {
    MutationRequest value{};
    value.kind = MutationKind::validate_queue;
    value.attempt = AttemptId{PublisherId::from_value(81), 4};
    value.queue = QueueId::from_value(1);
    return value;
  }
};

}  // namespace

QF_TEST(contract_network, a_response_for_another_attempt_is_not_reported) {
  PlayedCoordinator played{};
  Message wrong{};
  wrong.type = MessageType::mutation_response;
  wrong.mutation_response.attempt = AttemptId{PublisherId::from_value(81), 3};
  QF_REQUIRE(played.peer.send(wrong).ok());
  QF_CHECK(!played.client.send_mutation(PlayedCoordinator::request()).ok());
}

QF_TEST(contract_network, an_undecodable_answer_ends_the_wait) {
  PlayedCoordinator played{};
  Frame frame{};
  frame.type = static_cast<std::uint16_t>(MessageType::mutation_response);
  frame.payload = Bytes(3);
  QF_REQUIRE(played.peer.transport.send(encode_frame(frame)).ok());
  QF_CHECK(!played.client.send_mutation(PlayedCoordinator::request()).ok());
}

QF_TEST(contract_network, the_client_notices_a_closed_connection) {
  PlayedCoordinator played{};
  played.peer.transport.close();
  for (int round = 0; round < 500 && played.client.poll().ok(); ++round) {
    pause_ms(2);
  }
  QF_CHECK(!played.client.poll().ok());
  QF_CHECK(!played.client.admitted());
}

// ---- child processes and programs -------------------------------------------

QF_TEST(contract_network, child_arguments_arrive_unchanged) {
  const std::string directory = qftest::scratch_directory("arguments");
  const std::string result = directory + "/result.txt";
  // The options behind the name must still be options of their own.
  for (const char* name : {"ends\\", "holds\" a quote"}) {
    std::error_code error;
    std::filesystem::remove(result, error);
    const int code = exit_code_of({qftest::tool_path("qf_worker.exe"), "--name", name, "--port", "0",
                                   "--result-file", result});
    QF_CHECK_EQ(code, 3);
    QF_CHECK(read_text_file(result).ok());
  }
}

QF_TEST(contract_network, wrong_options_are_refused) {
  const std::string directory = qftest::scratch_directory("options");
  const std::string coordinator = qftest::tool_path("qf_coordinator.exe");
  const std::string worker = qftest::tool_path("qf_worker.exe");
  QF_REQUIRE(!coordinator.empty());
  QF_REQUIRE(!worker.empty());
  const std::vector<std::vector<std::string>> coordinator_options{
      {"--port", "70000", "--max-cycles", "1"},
      {"--port", "-1", "--max-cycles", "1"},
      {"--max-cycles", "1x"},
      {"--heartbeat-deadline-ms", "-5", "--max-cycles", "1"},
      {"--compact-every", "", "--max-cycles", "1"},
      {"--max-cycles", "1", "--name"},
      {"--max-cycles", "1", "--max-cycles", "1"},
      {"--max-cycles", "1", "extra"}};
  for (const auto& options : coordinator_options) {
    std::vector<std::string> command{coordinator, "--dir", directory, "--no-durability"};
    command.insert(command.end(), options.begin(), options.end());
    QF_CHECK_EQ(exit_code_of(command), 2);
  }
  const std::vector<std::vector<std::string>> worker_options{
      {"--port", "65536"}, {"--port", "1x"}, {"--node", "-1"},   {"--epoch", "0xZZ"},
      {"--batch", ""},     {"--name"},       {"--mode", "sing"}, {"--node", "1", "--node", "2"}};
  for (const auto& options : worker_options) {
    std::vector<std::string> command{worker};
    command.insert(command.end(), options.begin(), options.end());
    QF_CHECK_EQ(exit_code_of(command), 2);
  }
}

QF_TEST(contract_network, a_summary_that_cannot_be_written_is_a_failure) {
  const std::string directory = qftest::scratch_directory("summary");
  // The directory option names a file: no summary can be written below it.
  const std::string file = directory + "/file";
  QF_REQUIRE(write_text_file(file, "x").ok());
  QF_CHECK(exit_code_of({qftest::tool_path("qf_coordinator.exe"), "--no-durability", "--dir", file, "--max-cycles",
                         "1"}) != 0);
}

QF_TEST(contract_network, the_worker_program_reports_refused_work_as_a_failure) {
  Coordinator coordinator{};
  const std::string worker = qftest::tool_path("qf_worker.exe");
  const auto command = [&](const char* node, const std::string& epoch, const std::string& cls) {
    return std::vector<std::string>{worker,        "--port",  std::to_string(coordinator.server.port()),
                                    "--node",      node,      "--epoch",
                                    epoch,         "--class", cls,
                                    "--resource",  coordinator.resource.to_string(),
                                    "--pool",      coordinator.pool_id.to_string(),
                                    "--owner",     coordinator.owner.to_string(),
                                    "--publishes", "1",       "--name",
                                    std::string("w") + node};
  };
  const std::string epoch = coordinator.server.fabric().epoch().to_string();
  const std::string cls = coordinator.class_id.to_string();
  Service service{coordinator.server};
  QF_CHECK_EQ(exit_code_of(command("1", epoch, cls)), 0);
  QF_CHECK(exit_code_of(command("2", "0", cls)) != 0);
  QF_CHECK(exit_code_of(command("3", epoch, "0x99")) != 0);
}

#if defined(_WIN32)

QF_TEST(contract_network, a_child_that_ended_with_259_is_not_running) {
  const std::string shell = "C:/Windows/System32/WindowsPowerShell/v1.0/powershell.exe";
  auto child = ChildProcess::spawn({shell, "-NoProfile", "-NonInteractive", "-Command", "exit 259"});
  QF_REQUIRE(child.ok());
  const HANDLE process = ::OpenProcess(SYNCHRONIZE, FALSE, static_cast<DWORD>(child.value().pid()));
  QF_REQUIRE(process != nullptr);
  ::WaitForSingleObject(process, INFINITE);
  ::CloseHandle(process);
  QF_CHECK(!child.value().running());
  const auto code = child.value().wait();
  QF_REQUIRE(code.ok());
  QF_CHECK_EQ(code.value(), 259);
}

QF_TEST(contract_network, a_child_that_already_ended_can_be_terminated) {
  auto child = ChildProcess::spawn({qftest::tool_path("qf_worker.exe"), "--unknown"});
  QF_REQUIRE(child.ok());
  const HANDLE process = ::OpenProcess(SYNCHRONIZE, FALSE, static_cast<DWORD>(child.value().pid()));
  QF_REQUIRE(process != nullptr);
  ::WaitForSingleObject(process, INFINITE);
  ::CloseHandle(process);
  QF_CHECK(child.value().terminate().ok());
}

QF_TEST(contract_network, ended_children_leave_no_handle_behind) {
  const std::string worker = qftest::tool_path("qf_worker.exe");
  QF_CHECK_EQ(exit_code_of({worker, "--unknown"}), 2);
  DWORD before = 0;
  DWORD after = 0;
  QF_REQUIRE(::GetProcessHandleCount(::GetCurrentProcess(), &before) != FALSE);
  for (int index = 0; index < 30; ++index) {
    QF_CHECK_EQ(exit_code_of({worker, "--unknown"}), 2);
  }
  QF_REQUIRE(::GetProcessHandleCount(::GetCurrentProcess(), &after) != FALSE);
  QF_CHECK(after < before + 15);
}

QF_TEST(contract_network, a_replaced_child_does_not_run_on) {
  const std::string directory = qftest::scratch_directory("replaced");
  const std::string ready = directory + "/ready.txt";
  // The program ends by itself after its cycles should nobody stop it.
  auto child = ChildProcess::spawn({qftest::tool_path("qf_coordinator.exe"), "--no-durability", "--dir", directory,
                                    "--ready-file", ready, "--max-cycles", "1500"});
  QF_REQUIRE(child.ok());
  QF_REQUIRE(wait_for_file(ready, 2000, 10).ok());
  const HANDLE process =
      ::OpenProcess(SYNCHRONIZE | PROCESS_QUERY_LIMITED_INFORMATION, FALSE, static_cast<DWORD>(child.value().pid()));
  QF_REQUIRE(process != nullptr);
  auto successor = ChildProcess::spawn({qftest::tool_path("qf_worker.exe"), "--unknown"});
  QF_REQUIRE(successor.ok());
  child.value() = std::move(successor.value());
  ::WaitForSingleObject(process, INFINITE);
  DWORD code = 0;
  const BOOL known = ::GetExitCodeProcess(process, &code);
  ::CloseHandle(process);
  QF_REQUIRE(known != FALSE);
  // Terminated by its owner, not ended after all cycles.
  QF_CHECK_EQ(code, static_cast<DWORD>(137));
}

#endif
