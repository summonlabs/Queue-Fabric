// Queue Fabric - vendor-neutral queue lifecycle and occupancy governance runtime.
// Copyright 2026 Summon Software Labs.
// SPDX-License-Identifier: Apache-2.0
#include "qf/coordinator.hpp"

#include <algorithm>
#include <chrono>
#include <memory>
#include <optional>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

namespace qf {

namespace {

/// Connections above the configured maximum. They only hear the refusal.
constexpr std::size_t kRefusalSlots = 16;

/// Evidence one connection delivered for one queue.
struct Delivered {
  bool occupancy{false};
  Sequence sequence{};      ///< Last occupancy observation accepted from it.
  Provenance provenance{};
  bool backend{false};      ///< Drain evidence or a backend acknowledgement.
};

struct Connection {
  std::uint64_t id{0};
  TcpTransport transport{};
  FrameDecoder decoder{limits::kMaxFramePayloadBytes};
  WorkerSession session{};
  std::unordered_map<QueueId, Delivered> queues{};
  Bytes outbox{};  ///< Encoded frames the peer has not taken yet.
  std::size_t outbox_sent{0};
  bool closing{false};

  [[nodiscard]] std::size_t unsent() const noexcept { return outbox.size() - outbox_sent; }
};

/// Hands queued frames to the connection without waiting for the peer.
Status flush(Connection& connection) {
  while (connection.unsent() > 0) {
    const auto sent = connection.transport.send_some(
        std::span<const std::byte>(connection.outbox).subspan(connection.outbox_sent));
    if (!sent.ok()) {
      return sent.status();
    }
    if (sent.value() == 0) {
      return Status{};
    }
    connection.outbox_sent += sent.value();
  }
  connection.outbox.clear();
  connection.outbox_sent = 0;
  return Status{};
}

bool speaks_for(const WorkerSession& session, const Provenance& provenance) noexcept {
  return provenance.node == session.node && provenance.incarnation == session.incarnation &&
         provenance.boot == session.boot;
}

/// A principal that may administer the resource: its owner, or else any grantee.
OwnerId administrator_of(const ResourceRecord& resource) {
  if (has_capability(resource.authority.capabilities_of(resource.owner), Capability::admin)) {
    return resource.owner;
  }
  for (const auto& grant : resource.authority.grants) {
    if (has_capability(grant.capabilities, Capability::admin)) {
      return grant.owner;
    }
  }
  return OwnerId{};
}

Status send_message(Connection& connection, const Message& message) {
  const Bytes payload = encode_message(message);
  if (payload.empty()) {
    return Status{Code::internal, "message could not be encoded"};
  }
  Frame frame{};
  frame.type = static_cast<std::uint16_t>(message.type);
  frame.sequence = message.sequence;
  frame.payload = payload;
  const Bytes encoded = encode_frame(frame);
  if (encoded.empty()) {
    return Status{Code::capacity_exceeded, "frame exceeds the configured bound"};
  }
  // One slow reader must not hold up the single service thread: what the peer
  // does not take now waits in a bounded buffer.
  if (connection.unsent() > limits::kMaxFrameBufferBytes) {
    return Status{Code::capacity_exceeded, "peer does not read its messages"};
  }
  connection.outbox.erase(connection.outbox.begin(),
                          connection.outbox.begin() + static_cast<std::ptrdiff_t>(connection.outbox_sent));
  connection.outbox_sent = 0;
  connection.outbox.insert(connection.outbox.end(), encoded.begin(), encoded.end());
  const Status sent = flush(connection);
  if (sent.ok()) {
    ++connection.session.frames_out;
  }
  return sent;
}

}  // namespace

struct CoordinatorServer::Impl {
  /// Newest admitted life of a worker node.
  struct NodeLife {
    Incarnation incarnation{};
    BootId boot{};
  };

  CoordinatorConfig config{};
  IClock* clock{nullptr};
  IEventSink* sink{nullptr};
  std::unique_ptr<FileJournal> journal{};
  std::optional<Fabric> fabric{};
  TcpListener listener{};
  std::vector<Connection> connections{};
  std::unordered_map<ResourceId, OwnerId> resource_principals{};
  std::unordered_map<NodeId, NodeLife> node_lives{};
  CoordinatorStats stats{};
  std::uint64_t next_connection_id{1};
  std::uint32_t outbound_sequence{0};
  bool stopped{false};
  bool in_cycle{false};
  bool close_after_cycle{false};

  void service(Connection& connection, std::vector<std::byte>& buffer);
  void close_all();
  Status handle_message(Connection& connection, const Message& message);
  Status handle_hello(Connection& connection, const Message& message);
  Status handle_occupancy(Connection& connection, const Message& message);
  Status handle_mutation(Connection& connection, const Message& message);
  void handle_disconnect(Connection& connection, const char* reason);
  [[nodiscard]] OwnerId principal_for(QueueId queue);
  Status reply_error(Connection& connection, Code code, std::string_view text);
  [[nodiscard]] std::size_t active_worker_count() const noexcept;
  [[nodiscard]] CoordinatorStats snapshot_stats() const;
};

CoordinatorStats CoordinatorServer::Impl::snapshot_stats() const {
  CoordinatorStats snapshot = stats;
  const FabricStats fabric_stats = fabric->stats();
  snapshot.epoch = fabric->epoch();
  snapshot.workers = active_worker_count();
  snapshot.queues = fabric_stats.queues;
  snapshot.occupancy_overflow = fabric_stats.occupancy_overflow;
  snapshot.durable_records = fabric_stats.journal_records;
  snapshot.ambiguous_attempts = fabric->recovery_report().orphaned_begins;
  return snapshot;
}

OwnerId CoordinatorServer::Impl::principal_for(QueueId queue) {
  auto record = fabric->queue_record(queue);
  if (!record.ok()) {
    return OwnerId{};
  }
  const auto cached = resource_principals.find(record.value().def.resource);
  if (cached != resource_principals.end()) {
    return cached->second;
  }
  auto resource = fabric->resource_record(record.value().def.resource);
  if (!resource.ok()) {
    return OwnerId{};
  }
  resource_principals.emplace(resource.value().id, resource.value().owner);
  return resource.value().owner;
}

Status CoordinatorServer::Impl::reply_error(Connection& connection, Code code, std::string_view text) {
  Message reply{};
  reply.type = MessageType::error_message;
  reply.sequence = ++outbound_sequence;
  reply.error.code = code;
  reply.error.message.assign(text.substr(0, limits::kMaxMessageChars));
  return send_message(connection, reply);
}

std::size_t CoordinatorServer::Impl::active_worker_count() const noexcept {
  std::size_t count = 0;
  for (const auto& connection : connections) {
    if (!connection.closing && connection.session.handshaken && connection.session.role == Role::worker) {
      ++count;
    }
  }
  return count;
}

Status CoordinatorServer::Impl::handle_hello(Connection& connection, const Message& message) {
  const Hello& hello = message.hello;
  if (connection.session.handshaken) {
    // The identity of an admitted session is fixed.
    ++connection.session.frames_rejected;
    ++stats.frames_rejected;
    return reply_error(connection, Code::conflict, "connection is already admitted");
  }
  Message reply{};
  reply.type = MessageType::hello_ack;
  reply.sequence = ++outbound_sequence;
  reply.hello_ack.coordinator_epoch = fabric->epoch();
  reply.hello_ack.coordinator_incarnation = stats.coordinator_incarnation;

  if (!hello.node.valid() || !hello.incarnation.valid() || !hello.boot.valid()) {
    reply.hello_ack.accepted = false;
    reply.hello_ack.code = Code::malformed_input;
    reply.hello_ack.message = "hello requires node, incarnation and boot identity";
    ++connection.session.frames_rejected;
    return send_message(connection, reply);
  }

  // A worker must state the coordinator epoch it believes it is talking to.
  // An absent epoch is UNKNOWN, and UNKNOWN is never admitted; a superseded
  // epoch means its occupancy and completions belong to an earlier life.
  if (hello.role == Role::worker) {
    if (!hello.epoch.valid()) {
      reply.hello_ack.accepted = false;
      reply.hello_ack.code = Code::stale_epoch;
      reply.hello_ack.message = "a coordinator epoch is required for admission";
      ++stats.stale_epoch_rejections;
      return send_message(connection, reply);
    }
    if (hello.epoch != fabric->epoch()) {
      reply.hello_ack.accepted = false;
      reply.hello_ack.code = Code::stale_epoch;
      reply.hello_ack.message = "presented epoch is not the current coordinator epoch";
      ++stats.stale_epoch_rejections;
      return send_message(connection, reply);
    }
  }

  // A node that reconnects with an older incarnation than the one already
  // admitted is a superseded process.
  for (const auto& existing : connections) {
    if (!existing.session.handshaken || existing.session.node != hello.node) {
      continue;
    }
    if (hello.incarnation < existing.session.incarnation) {
      reply.hello_ack.accepted = false;
      reply.hello_ack.code = Code::stale_incarnation;
      reply.hello_ack.message = "publisher incarnation is superseded by an admitted session";
      ++stats.stale_incarnation_rejections;
      return send_message(connection, reply);
    }
  }
  if (hello.role == Role::worker) {
    // The newest life stays known after its connection ended.
    const auto known = node_lives.find(hello.node);
    if (known != node_lives.end() &&
        (hello.incarnation < known->second.incarnation ||
         (hello.incarnation == known->second.incarnation && hello.boot != known->second.boot))) {
      const bool older = hello.incarnation < known->second.incarnation;
      reply.hello_ack.accepted = false;
      reply.hello_ack.code = older ? Code::stale_incarnation : Code::stale_boot;
      reply.hello_ack.message = older ? "publisher incarnation is superseded by a newer one"
                                      : "publisher incarnation belongs to another boot";
      ++stats.stale_incarnation_rejections;
      return send_message(connection, reply);
    }
    if (known == node_lives.end() && node_lives.size() >= limits::kMaxProvenanceNodes) {
      reply.hello_ack.accepted = false;
      reply.hello_ack.code = Code::capacity_exceeded;
      reply.hello_ack.message = "node table is full";
      return send_message(connection, reply);
    }
  }

  const auto superseded = [&](const Connection& other) {
    return !other.closing && other.session.handshaken && hello.role == Role::worker &&
           other.session.role == Role::worker && other.session.node == hello.node &&
           other.session.incarnation < hello.incarnation;
  };
  std::size_t admitted = 0;
  for (const auto& other : connections) {
    if (!other.closing && other.session.handshaken && !superseded(other)) {
      ++admitted;
    }
  }
  if (admitted >= config.max_connections) {
    reply.hello_ack.accepted = false;
    reply.hello_ack.code = Code::capacity_exceeded;
    reply.hello_ack.message = "connection capacity is exhausted";
    return send_message(connection, reply);
  }
  // The newer life fences the older one before it may publish anything itself.
  for (auto& other : connections) {
    if (superseded(other)) {
      reply_error(other, Code::stale_incarnation, "publisher incarnation is superseded");
      handle_disconnect(other, "publisher-incarnation-superseded");
    }
  }
  if (hello.role == Role::worker) {
    node_lives[hello.node] = NodeLife{hello.incarnation, hello.boot};
  }

  connection.session.handshaken = true;
  connection.session.role = hello.role;
  connection.session.node = hello.node;
  connection.session.incarnation = hello.incarnation;
  connection.session.boot = hello.boot;
  connection.session.epoch = fabric->epoch();
  connection.session.name = hello.name;
  connection.session.last_activity = clock->now_nanos();
  reply.hello_ack.accepted = true;
  reply.hello_ack.code = Code::ok;
  reply.hello_ack.message = "admitted";
  return send_message(connection, reply);
}

Status CoordinatorServer::Impl::handle_occupancy(Connection& connection, const Message& message) {
  const Epoch current = fabric->epoch();
  std::size_t accepted = 0;
  std::size_t rejected = 0;
  for (const auto& sample : message.occupancy.samples) {
    // Only an admitted worker publishes, and only under its own identity.
    if (connection.session.role != Role::worker || !speaks_for(connection.session, sample.provenance)) {
      ++rejected;
      continue;
    }
    if (!sample.queue.valid() || (sample.epoch.valid() && sample.epoch != current)) {
      ++rejected;
      if (sample.epoch.valid() && sample.epoch != current) {
        ++stats.stale_epoch_rejections;
      }
      continue;
    }
    const OwnerId principal = principal_for(sample.queue);
    if (!principal.valid()) {
      ++rejected;
      continue;
    }
    MutationContext context{};
    context.principal = principal;
    context.provenance = sample.provenance;
    context.epoch = current;
    const auto outcome = fabric->ingest_occupancy(context, sample);
    if (outcome.ok()) {
      ++accepted;
      if (!outcome.value().replayed) {
        Delivered& delivered = connection.queues[sample.queue];
        delivered.occupancy = true;
        delivered.sequence = sample.sequence;
        delivered.provenance = sample.provenance;
      }
    } else {
      ++rejected;
    }
  }
  stats.occupancy_accepted += accepted;
  stats.occupancy_rejected += rejected;
  if (rejected > 0) {
    ++stats.revalidations_required;
  }
  return Status{};
}

Status CoordinatorServer::Impl::handle_mutation(Connection& connection, const Message& message) {
  Message reply{};
  reply.type = MessageType::mutation_response;
  reply.sequence = ++outbound_sequence;
  reply.mutation_response.attempt = message.mutation.attempt;
  const MutationRequest& request = message.mutation;
  const auto* published = std::get_if<OccupancyPayload>(&request.payload);
  // An admitted worker mutates under its own identity only; incomplete
  // provenance is left to the fabric, which names the reason.
  Status refusal{};
  if (connection.session.role != Role::worker) {
    refusal = Status{Code::authority_denied, "a monitor may not mutate"};
  } else if ((request.provenance.valid() && !speaks_for(connection.session, request.provenance)) ||
             (published != nullptr && published->sample.provenance.valid() &&
              !speaks_for(connection.session, published->sample.provenance)) ||
             (request.provenance.valid() && request.attempt.publisher != request.provenance.publisher)) {
    refusal = Status{Code::authority_denied, "mutation does not carry the admitted identity"};
  }
  const Result<MutationOutcome> outcome = refusal.ok() ? fabric->apply(request) : Result<MutationOutcome>(refusal);
  if (outcome.ok()) {
    reply.mutation_response.queue = outcome.value().queue;
    reply.mutation_response.code = Code::ok;
    reply.mutation_response.message = outcome.value().rule;
    reply.mutation_response.generation = outcome.value().generation;
    reply.mutation_response.replayed = outcome.value().replayed;
    if (outcome.value().replayed) {
      ++stats.mutations_replayed;
    } else {
      ++stats.mutations_applied;
      if (published != nullptr) {
        Delivered& delivered = connection.queues[outcome.value().queue];
        delivered.occupancy = true;
        delivered.sequence = published->sample.sequence;
        delivered.provenance = published->sample.provenance;
      } else if (is_dynamic(request.kind)) {
        connection.queues[outcome.value().queue].backend = true;
      }
    }
  } else {
    reply.mutation_response.code = outcome.status().code();
    reply.mutation_response.message = outcome.status().message();
    ++stats.mutations_rejected;
  }
  return send_message(connection, reply);
}

Status CoordinatorServer::Impl::handle_message(Connection& connection, const Message& message) {
  if (connection.session.handshaken) {
    connection.session.last_activity = clock->now_nanos();
  }
  ++connection.session.messages_handled;

  if (!connection.session.handshaken && message.type != MessageType::hello) {
    ++connection.session.frames_rejected;
    return reply_error(connection, Code::authority_denied, "first message must be a hello");
  }
  switch (message.type) {
    case MessageType::hello:
      return handle_hello(connection, message);
    case MessageType::heartbeat:
      if (message.heartbeat.epoch.valid() && message.heartbeat.epoch != fabric->epoch()) {
        ++stats.stale_epoch_rejections;
        return reply_error(connection, Code::stale_epoch, "heartbeat epoch is superseded");
      }
      return Status{};
    case MessageType::occupancy_batch:
      return handle_occupancy(connection, message);
    case MessageType::mutation:
      return handle_mutation(connection, message);
    case MessageType::stats_request: {
      Message reply{};
      reply.type = MessageType::stats_response;
      reply.sequence = ++outbound_sequence;
      reply.stats = snapshot_stats();
      return send_message(connection, reply);
    }
    case MessageType::shutdown:
      stopped = true;
      return Status{};
    default:
      ++connection.session.frames_rejected;
      ++stats.frames_rejected;
      return reply_error(connection, Code::unsupported, "message type is not accepted from a peer");
  }
}

void CoordinatorServer::Impl::handle_disconnect(Connection& connection, const char* reason) {
  if (connection.closing) {
    return;
  }
  connection.closing = true;
  ++stats.connections_lost;
  connection.transport.close();
  const Epoch current = fabric->epoch();
  for (const auto& [queue, delivered] : connection.queues) {
    const auto record = fabric->queue_record(queue);
    if (!record.ok()) {
      continue;
    }
    // Evidence that somebody else has published since then stays trusted.
    const OccupancyState& occupancy = record.value().occupancy;
    const bool still_shown = delivered.occupancy && occupancy.present && occupancy.sequence == delivered.sequence &&
                             occupancy.provenance.publisher == delivered.provenance.publisher &&
                             occupancy.provenance.incarnation == delivered.provenance.incarnation &&
                             occupancy.provenance.boot == delivered.provenance.boot;
    if (!still_shown && !delivered.backend) {
      continue;
    }
    const auto resource = fabric->resource_record(record.value().def.resource);
    if (!resource.ok()) {
      continue;
    }
    const Status invalidated = fabric->invalidate_evidence(queue, administrator_of(resource.value()), current, reason);
    if (invalidated.ok()) {
      ++stats.revalidations_required;
    }
  }
}

void CoordinatorServer::Impl::close_all() {
  close_after_cycle = false;
  for (auto& connection : connections) {
    handle_disconnect(connection, "coordinator-stopped");
  }
  connections.clear();
  listener.close();
}

CoordinatorServer::CoordinatorServer(CoordinatorConfig config, IClock& clock, IEventSink* sink)
    : impl_(std::make_unique<Impl>()) {
  impl_->config = std::move(config);
  impl_->clock = &clock;
  impl_->sink = sink;
  FabricConfig fabric_config = impl_->config.fabric;
  if (!impl_->config.journal_path.empty()) {
    JournalConfig journal_config{};
    journal_config.path = impl_->config.journal_path;
    journal_config.sync_on_commit = impl_->config.sync_on_commit;
    impl_->journal = std::make_unique<FileJournal>(journal_config);
    fabric_config.durable = true;
  }
  impl_->fabric.emplace(fabric_config, clock, impl_->journal.get(), sink);
}

CoordinatorServer::~CoordinatorServer() { stop(); }

Status CoordinatorServer::start() {
  impl_->stopped = false;
  // The port comes first: a start that fails must not advance the durable epoch.
  auto listener = TcpListener::bind(impl_->config.host, impl_->config.port, impl_->config.max_connections);
  if (!listener.ok()) {
    return listener.status();
  }
  const Status recovered = impl_->fabric->recover();
  if (!recovered.ok()) {
    return recovered;
  }
  ++impl_->stats.recoveries;
  impl_->stats.coordinator_incarnation = Incarnation::from_value(impl_->fabric->epoch().value());
  impl_->listener = std::move(listener.value());
  impl_->stats.epoch = impl_->fabric->epoch();
  return Status{};
}

std::uint16_t CoordinatorServer::port() const noexcept { return impl_->listener.port(); }

void CoordinatorServer::Impl::service(Connection& connection, std::vector<std::byte>& buffer) {
  if (const std::size_t waiting = connection.unsent(); waiting > 0) {
    if (!flush(connection).ok()) {
      handle_disconnect(connection, "transport-send-failed");
      return;
    }
    if (connection.session.handshaken && connection.unsent() < waiting) {
      connection.session.last_activity = clock->now_nanos();
    }
  }
  // A peer that does not take its answers is not asked for more work.
  std::size_t frames_this_cycle = 0;
  while (frames_this_cycle < config.max_frames_per_cycle && !connection.closing &&
         connection.unsent() <= limits::kMaxFrameBufferBytes) {
    // Frames that already arrived come first: no further input may follow them.
    auto frame = connection.decoder.next();
    if (frame.ok()) {
      ++frames_this_cycle;
      ++connection.session.frames_in;
      ++stats.frames_received;
      auto decoded = decode_message(frame.value().payload);
      if (!decoded.ok() || static_cast<std::uint16_t>(decoded.value().type) != frame.value().type ||
          decoded.value().sequence != frame.value().sequence) {
        ++connection.session.frames_rejected;
        ++stats.frames_rejected;
        reply_error(connection, Code::malformed_input, "frame body could not be decoded");
        continue;
      }
      if (!handle_message(connection, decoded.value()).ok()) {
        handle_disconnect(connection, "message-handling-failed");
      }
      continue;
    }
    if (frame.status().code() != Code::not_found) {
      ++connection.session.frames_rejected;
      ++stats.frames_rejected;
      handle_disconnect(connection, "frame-decoder-failed");
      return;
    }
    if (!connection.transport.readable(0)) {
      return;
    }
    // Never more than the decoder can take, whatever buffer is configured.
    const std::size_t room = limits::kMaxFramePayloadBytes + kFrameHeaderBytes - connection.decoder.buffered();
    const auto received =
        connection.transport.receive(std::span<std::byte>(buffer).first(std::min(buffer.size(), room)));
    if (!received.ok()) {
      if (received.status().code() != Code::busy) {
        handle_disconnect(connection, "transport-receive-failed");
      }
      return;
    }
    if (received.value() == 0) {
      handle_disconnect(connection, "publisher-connection-closed");
      return;
    }
    if (connection.session.handshaken) {
      connection.session.last_activity = clock->now_nanos();
    }
    if (!connection.decoder.push(std::span<const std::byte>(buffer.data(), received.value())).ok()) {
      ++connection.session.frames_rejected;
      ++stats.frames_rejected;
      handle_disconnect(connection, "frame-buffer-bound-exceeded");
    }
  }
}

Status CoordinatorServer::run_once(std::uint32_t accept_timeout_ms) {
  if (impl_->stopped) {
    return Status{Code::shutting_down, "coordinator is stopped"};
  }
  // An event sink may stop the server while a connection is being served; the
  // connections are then closed when the cycle is over.
  struct CycleGuard {
    Impl& impl;
    explicit CycleGuard(Impl& target) : impl(target) { impl.in_cycle = true; }
    CycleGuard(const CycleGuard&) = delete;
    CycleGuard& operator=(const CycleGuard&) = delete;
    ~CycleGuard() {
      impl.in_cycle = false;
      if (impl.close_after_cycle) {
        impl.close_all();
      }
    }
  } guard{*impl_};

  // 1. Accept. A few connections above the maximum are taken as well, so that
  //    they hear a refusal instead of waiting for an answer without end.
  if (impl_->listener.open()) {
    Status waited{Code::capacity_exceeded, "connection table is full"};
    const std::size_t count = impl_->connections.size();
    if (count < impl_->config.max_connections || count - impl_->config.max_connections < kRefusalSlots) {
      auto accepted = impl_->listener.accept(accept_timeout_ms);
      if (accepted.ok()) {
        Connection connection{};
        connection.id = impl_->next_connection_id++;
        connection.transport = std::move(accepted.value());
        connection.session.id = connection.id;
        connection.session.peer = connection.transport.peer();
        connection.session.last_activity = impl_->clock->now_nanos();
        connection.transport.set_no_delay();
        connection.transport.set_keepalive();
        impl_->connections.push_back(std::move(connection));
        ++impl_->stats.connections_accepted;
      }
      waited = accepted.status();
    }
    if (!waited.ok() && waited.code() != Code::not_found) {
      // Nothing was waited for: do not turn the service loop into a spin.
      std::this_thread::sleep_for(std::chrono::milliseconds(accept_timeout_ms));
    }
  }

  // 2. Service every connection.
  std::vector<std::byte> buffer(std::max<std::size_t>(impl_->config.receive_buffer_bytes, 1));
  for (auto& connection : impl_->connections) {
    if (!connection.closing) {
      impl_->service(connection, buffer);
    }
  }

  // 3. Liveness: a peer that stopped sending beyond the deadline is gone, and
  //    its evidence is invalidated rather than trusted. A connection that was
  //    never admitted does not keep its place either.
  const Nanos now = impl_->clock->now_nanos();
  for (auto& connection : impl_->connections) {
    if (connection.closing) {
      continue;
    }
    // A clock that went back must not extend the trust in a silent peer.
    connection.session.last_activity = std::min(connection.session.last_activity, now);
    if (impl_->config.heartbeat_deadline > 0 &&
        now - connection.session.last_activity > impl_->config.heartbeat_deadline) {
      ++impl_->stats.liveness_expirations;
      impl_->handle_disconnect(connection, "publisher-liveness-expired");
    }
  }

  // 4. Reap closed connections.
  impl_->connections.erase(std::remove_if(impl_->connections.begin(), impl_->connections.end(),
                                          [](const Connection& connection) { return connection.closing; }),
                           impl_->connections.end());
  return Status{};
}

Result<Epoch> CoordinatorServer::advance_epoch() {
  // The coordinator acts as the administrative principal for epoch advancement.
  Provenance provenance{};
  provenance.publisher = PublisherId::from_value(1);
  provenance.node = NodeId::from_value(1);
  provenance.incarnation = Incarnation::from_value(impl_->stats.coordinator_incarnation.valid()
                                                       ? impl_->stats.coordinator_incarnation.value()
                                                       : 1);
  provenance.epoch = impl_->fabric->epoch();
  provenance.sequence = Sequence::from_value(impl_->outbound_sequence + 1);
  provenance.boot = impl_->fabric->boot();

  OwnerId owner{};
  for (const auto& resource : impl_->fabric->all_resources()) {
    owner = administrator_of(resource);
    if (owner.valid()) {
      break;
    }
  }
  auto advanced = impl_->fabric->advance_epoch(owner, provenance);
  if (!advanced.ok()) {
    return advanced.status();
  }
  Message notice{};
  notice.type = MessageType::epoch_advance;
  notice.epoch = advanced.value();
  for (auto& connection : impl_->connections) {
    if (connection.closing) {
      continue;
    }
    notice.sequence = ++impl_->outbound_sequence;
    if (!send_message(connection, notice).ok()) {
      impl_->handle_disconnect(connection, "epoch-notice-not-delivered");
    }
  }
  impl_->stats.epoch = advanced.value();
  return advanced;
}

bool CoordinatorServer::stopped() const noexcept { return impl_->stopped; }

void CoordinatorServer::stop() noexcept {
  impl_->stopped = true;
  if (impl_->in_cycle) {
    impl_->close_after_cycle = true;
    return;
  }
  impl_->close_all();
}

Fabric& CoordinatorServer::fabric() noexcept { return *impl_->fabric; }
const Fabric& CoordinatorServer::fabric() const noexcept { return *impl_->fabric; }

std::vector<WorkerSession> CoordinatorServer::sessions() const {
  std::vector<WorkerSession> out;
  out.reserve(impl_->connections.size());
  for (const auto& connection : impl_->connections) {
    WorkerSession session = connection.session;
    session.subscribed_queues = connection.queues.size();
    out.push_back(std::move(session));
  }
  return out;
}

CoordinatorStats CoordinatorServer::stats() const { return impl_->snapshot_stats(); }

std::size_t CoordinatorServer::active_connections() const { return impl_->connections.size(); }

Status CoordinatorServer::send_to(std::uint64_t session_id, const Message& message) {
  for (auto& connection : impl_->connections) {
    if (connection.id == session_id && !connection.closing) {
      return send_message(connection, message);
    }
  }
  return Status{Code::not_found, "session is not connected"};
}

}  // namespace qf
