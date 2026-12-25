// Queue Fabric - vendor-neutral queue lifecycle and occupancy governance runtime.
// Copyright 2026 Summon Software Labs.
// SPDX-License-Identifier: Apache-2.0
//
// Worker process. Publishes occupancy for queues of one resource over a real
// framed TCP transport and reports its outcomes to a result file.
#include <algorithm>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <limits>
#include <set>
#include <string>
#include <system_error>
#include <thread>
#include <vector>

#include "qf/process.hpp"
#include "qf/worker.hpp"

namespace {

struct Options {
  std::string host{"127.0.0.1"};
  std::uint16_t port{0};
  std::uint64_t node{1};
  std::uint64_t incarnation{1};
  std::uint64_t epoch{0};  ///< 0 means "no epoch known": admission is then refused.
  std::uint64_t resource{0};
  std::uint64_t class_id{0};
  std::uint64_t class_generation{1};
  std::uint64_t pool{0};
  std::uint64_t pool_generation{1};
  std::uint64_t owner{0};
  std::uint64_t queues{1};
  std::uint64_t publishes{4};
  std::uint64_t batch{1};
  std::uint64_t occupancy_bytes{512};
  std::uint64_t occupancy_packets{4};
  std::uint64_t interval_us{0};
  std::uint64_t stay_alive_ms{0};
  std::uint64_t heartbeat_every{0};
  std::string result_file{};
  std::string name{"worker"};
  std::string mode{"publish"};
  std::vector<std::uint64_t> existing_queues{};
};

/// Reads a whole number, decimal or hexadecimal with the prefix 0x. Nothing may
/// follow it.
bool to_number(const std::string& text, std::uint64_t& out) {
  const bool hexadecimal = text.rfind("0x", 0) == 0 || text.rfind("0X", 0) == 0;
  const char* const begin = text.data() + (hexadecimal ? 2 : 0);
  const char* const end = text.data() + text.size();
  const auto result = std::from_chars(begin, end, out, hexadecimal ? 16 : 10);
  return result.ec == std::errc{} && result.ptr == end;
}

bool parse(int argc, char** argv, Options& options) {
  std::set<std::string> seen;
  for (int index = 1; index < argc; ++index) {
    const std::string argument = argv[index];
    if (argument != "--queue" && !seen.insert(argument).second) {
      std::fprintf(stderr, "repeated argument: %s\n", argument.c_str());
      return false;
    }
    std::string* text = nullptr;
    std::uint64_t* target = nullptr;
    std::uint64_t port = 0;
    std::uint64_t queue = 0;
    std::uint64_t maximum = std::numeric_limits<std::uint64_t>::max();
    if (argument == "--host") {
      text = &options.host;
    } else if (argument == "--name") {
      text = &options.name;
    } else if (argument == "--mode") {
      text = &options.mode;
    } else if (argument == "--result-file") {
      text = &options.result_file;
    } else if (argument == "--port") {
      target = &port;
      maximum = std::numeric_limits<std::uint16_t>::max();
    } else if (argument == "--node") {
      target = &options.node;
      maximum = (maximum - 1) / 16;  // the publisher identity is derived from it
    } else if (argument == "--incarnation") {
      target = &options.incarnation;
    } else if (argument == "--epoch") {
      target = &options.epoch;
    } else if (argument == "--resource") {
      target = &options.resource;
    } else if (argument == "--class") {
      target = &options.class_id;
    } else if (argument == "--class-generation") {
      target = &options.class_generation;
    } else if (argument == "--pool") {
      target = &options.pool;
    } else if (argument == "--pool-generation") {
      target = &options.pool_generation;
    } else if (argument == "--owner") {
      target = &options.owner;
    } else if (argument == "--queues") {
      target = &options.queues;
    } else if (argument == "--queue") {
      target = &queue;
    } else if (argument == "--publishes") {
      target = &options.publishes;
    } else if (argument == "--batch") {
      target = &options.batch;
    } else if (argument == "--occupancy-bytes") {
      target = &options.occupancy_bytes;
    } else if (argument == "--occupancy-packets") {
      target = &options.occupancy_packets;
    } else if (argument == "--interval-us") {
      target = &options.interval_us;
      maximum = static_cast<std::uint64_t>(std::numeric_limits<std::int32_t>::max());
    } else if (argument == "--stay-alive-ms") {
      target = &options.stay_alive_ms;
      maximum = static_cast<std::uint64_t>(std::numeric_limits<std::int32_t>::max());
    } else if (argument == "--heartbeat-every") {
      target = &options.heartbeat_every;
    } else {
      std::fprintf(stderr, "unknown argument: %s\n", argument.c_str());
      return false;
    }
    if (index + 1 >= argc || std::string(argv[index + 1]).rfind("--", 0) == 0) {
      std::fprintf(stderr, "missing value for %s\n", argument.c_str());
      return false;
    }
    const std::string value = argv[++index];
    if (text != nullptr) {
      *text = value;
      continue;
    }
    if (!to_number(value, *target) || *target > maximum) {
      std::fprintf(stderr, "invalid number for %s: %s\n", argument.c_str(), value.c_str());
      return false;
    }
    if (argument == "--port") {
      options.port = static_cast<std::uint16_t>(port);
    } else if (argument == "--queue") {
      options.existing_queues.push_back(queue);
    }
  }
  if (options.mode != "publish" && options.mode != "stall") {
    std::fprintf(stderr, "unknown mode: %s\n", options.mode.c_str());
    return false;
  }
  return true;
}

std::string hex(std::uint64_t value) {
  static constexpr char kDigits[] = "0123456789abcdef";
  std::string out(18, '0');
  out[0] = '0';
  out[1] = 'x';
  for (int i = 0; i < 16; ++i) {
    out[2 + static_cast<std::size_t>(i)] = kDigits[(value >> (4 * (15 - i))) & 0xFu];
  }
  return out;
}

}  // namespace

int main(int argc, char** argv) {
  Options options{};
  if (!parse(argc, argv, options)) {
    return 2;
  }

  qf::SteadyClock clock{};
  const qf::PublisherId publisher = qf::PublisherId::from_value(options.node * 16 + 1);
  qf::WorkerConfig config{};
  config.host = options.host;
  config.port = options.port;
  config.node = qf::NodeId::from_value(options.node);
  config.incarnation = qf::Incarnation::from_value(options.incarnation);
  config.epoch = qf::Epoch::from_value(options.epoch);
  config.boot = qf::BootId{options.incarnation, options.node};
  config.name = options.name;

  qf::WorkerClient client{config, clock};
  std::string result;
  const auto finish = [&](int code) {
    if (!options.result_file.empty()) {
      const qf::Status written = qf::write_text_file(options.result_file, result);
      if (!written.ok()) {
        std::fprintf(stderr, "result file failed: %s\n", written.to_string().c_str());
        code = code == 0 ? 8 : code;
      }
    }
    std::fputs(result.c_str(), stdout);
    std::fflush(stdout);
    client.close();
    return code;
  };

  const qf::Status connected = client.connect();
  if (!connected.ok()) {
    result = "connect=failed code=" + std::string(qf::to_string(connected.code())) + "\n";
    return finish(3);
  }
  auto ack = client.handshake();
  if (!ack.ok()) {
    result = "handshake=error code=" + std::string(qf::to_string(ack.status().code())) + "\n";
    return finish(4);
  }
  result += std::string("handshake=") + (ack.value().accepted ? "accepted" : "rejected") + "\n";
  result += "handshake_code=" + std::string(qf::to_string(ack.value().code)) + "\n";
  result += "handshake_message=" + ack.value().message + "\n";
  result += "coordinator_epoch=" + hex(ack.value().coordinator_epoch.value()) + "\n";
  if (!ack.value().accepted) {
    return finish(5);
  }

  if (options.mode == "stall") {
    const std::uint64_t millis = options.stay_alive_ms == 0 ? 200 : options.stay_alive_ms;
    std::this_thread::sleep_for(std::chrono::milliseconds(millis));
    result += "mode=stall\n";
    return finish(0);
  }

  const qf::Epoch epoch = ack.value().coordinator_epoch;
  qf::MutationContext context{};
  context.principal = qf::OwnerId::from_value(options.owner);
  context.epoch = epoch;
  qf::Provenance provenance{};
  provenance.publisher = publisher;
  provenance.node = config.node;
  provenance.incarnation = config.incarnation;
  provenance.epoch = epoch;
  provenance.boot = config.boot;

  std::vector<qf::QueueId> queues;
  for (const auto raw : options.existing_queues) {
    queues.push_back(qf::QueueId::from_value(raw));
  }

  std::uint64_t declared = 0;
  std::uint64_t declare_rejected = 0;
  std::uint64_t sequence_counter = 1;
  for (std::uint64_t index = 0; index < options.queues; ++index) {
    provenance.sequence = qf::Sequence::from_value(sequence_counter);
    context.provenance = provenance;
    qf::MutationRequest request{};
    request.kind = qf::MutationKind::declare_queue;
    request.attempt = qf::AttemptId{publisher, sequence_counter};
    request.expected_epoch = epoch;
    request.principal = context.principal;
    request.provenance = provenance;
    qf::DeclareQueuePayload payload{};
    payload.resource = qf::ResourceId::from_value(options.resource);
    payload.name = options.name + "-q" + std::to_string(index);
    payload.depth = 64;
    payload.cls.id = qf::ClassId::from_value(options.class_id);
    payload.cls.generation = qf::Generation::from_value(options.class_generation);
    payload.pool.id = qf::PoolId::from_value(options.pool);
    payload.pool.generation = qf::Generation::from_value(options.pool_generation);
    payload.pool.capacity_bytes = 1u << 20;
    payload.thresholds.low_watermark_bytes = 1024;
    payload.thresholds.high_watermark_bytes = 4096;
    payload.thresholds.max_occupancy_bytes = 8192;
    payload.thresholds.max_packets = 4096;
    request.payload = std::move(payload);
    ++sequence_counter;
    auto response = client.send_mutation(request);
    if (response.ok() && response.value().code == qf::Code::ok) {
      ++declared;
      if (response.value().queue.valid()) {
        queues.push_back(response.value().queue);
      }
    } else {
      ++declare_rejected;
      if (result.find("first_declare_error") == std::string::npos && response.ok()) {
        result += "first_declare_error=" + std::string(qf::to_string(response.value().code)) + "\n";
      }
    }
  }
  result += "declared=" + std::to_string(declared) + "\n";
  result += "declare_rejected=" + std::to_string(declare_rejected) + "\n";
  result += "queue_count=" + std::to_string(queues.size()) + "\n";
  if (!queues.empty()) {
    result += "first_queue=" + hex(queues.front().value()) + "\n";
  }

  std::uint64_t published = 0;
  std::uint64_t publish_failures = 0;
  std::vector<qf::OccupancySample> batch;
  const auto flush = [&]() {
    if (batch.empty()) {
      return;
    }
    const qf::Status sent = client.publish(batch);
    if (sent.ok()) {
      published += batch.size();
    } else {
      publish_failures += batch.size();
    }
    batch.clear();
  };

  for (std::uint64_t round = 0; round < options.publishes && !queues.empty(); ++round) {
    for (const auto& queue : queues) {
      qf::OccupancySample sample{};
      sample.queue = queue;
      sample.queue_generation = qf::Generation::from_value(1);
      sample.bytes = options.occupancy_bytes;
      sample.packets = options.occupancy_packets;
      sample.epoch = epoch;
      sample.sequence = qf::Sequence::from_value(sequence_counter);
      provenance.sequence = sample.sequence;
      ++sequence_counter;
      sample.observed_at = clock.now_nanos();
      sample.provenance = provenance;
      batch.push_back(sample);
      if (batch.size() >= options.batch) {
        flush();
      }
    }
    flush();
    if (options.interval_us != 0) {
      std::this_thread::sleep_for(std::chrono::microseconds(options.interval_us));
    }
    if (options.heartbeat_every != 0 && (round + 1) % options.heartbeat_every == 0) {
      client.send_heartbeat();
    }
  }
  result += "published=" + std::to_string(published) + "\n";
  result += "publish_failures=" + std::to_string(publish_failures) + "\n";
  result += "frames_sent=" + std::to_string(client.frames_sent()) + "\n";
  result += "frames_rejected=" + std::to_string(client.frames_rejected()) + "\n";

  bool connected_until_end = true;
  if (options.stay_alive_ms != 0) {
    std::uint64_t elapsed = 0;
    while (elapsed < options.stay_alive_ms) {
      const std::uint64_t slice = std::min<std::uint64_t>(10, options.stay_alive_ms - elapsed);
      std::this_thread::sleep_for(std::chrono::milliseconds(slice));
      elapsed += slice;
      if (options.heartbeat_every != 0 && !client.send_heartbeat().ok()) {
        connected_until_end = false;
        result += "connection=lost\n";
        break;
      }
    }
  }
  if (!connected_until_end) {
    return finish(7);
  }
  // Refused or undelivered work is not a success.
  return finish(declare_rejected != 0 || publish_failures != 0 ? 6 : 0);
}
