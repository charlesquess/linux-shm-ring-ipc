#include "shm_ring.hpp"

#include <sys/wait.h>

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <exception>
#include <iomanip>
#include <iostream>
#include <numeric>
#include <string>
#include <vector>

namespace {

using demo::SharedHeader;
using demo::SharedRing;
using demo::SlotHeader;
using demo::fnv1a;
using demo::now_ns;
using demo::sem_post_retry;
using demo::sem_wait_retry;

struct ConsumerStats {
  std::uint64_t verified = 0;
  std::uint64_t errors = 0;
  std::uint64_t bytes = 0;
  double verified_avg_us = 0.0;
  double avg_us = 0.0;
  double p50_us = 0.0;
  double p95_us = 0.0;
  double p99_us = 0.0;
  double max_us = 0.0;
};

void fill_payload(std::uint8_t* data, std::uint32_t len, std::uint64_t seq) {
  for (std::uint32_t i = 0; i < len; ++i) {
    data[i] = static_cast<std::uint8_t>((seq + i * 31u) & 0xffu);
  }
}

void produce(SharedRing& ring, std::uint64_t messages) {
  SharedHeader* h = ring.header();
  const std::uint32_t cap = ring.capacity();
  const std::uint32_t len = ring.slot_size();
  for (std::uint64_t seq = 1; seq <= messages; ++seq) {
    sem_wait_retry(&h->not_full);
    const std::uint32_t tail = h->tail.load(std::memory_order_relaxed);
    auto* slot = ring.slot(tail);
    auto* slot_header = reinterpret_cast<SlotHeader*>(slot);
    std::uint8_t* payload = ring.payload(tail);
    fill_payload(payload, len, seq);
    slot_header->seq = seq;
    slot_header->len = len;
    slot_header->checksum = fnv1a(payload, len);
    slot_header->timestamp_ns = now_ns();
    h->tail.store((tail + 1) % cap, std::memory_order_release);
    h->produced.fetch_add(1, std::memory_order_relaxed);
    sem_post_retry(&h->not_empty);
  }
}

ConsumerStats consume(SharedRing& ring, std::uint64_t messages) {
  SharedHeader* h = ring.header();
  const std::uint32_t cap = ring.capacity();
  std::vector<double> latency_us;
  latency_us.reserve(messages);
  ConsumerStats stats;
  double verified_ns = 0;
  for (std::uint64_t expected = 1; expected <= messages; ++expected) {
    sem_wait_retry(&h->not_empty);
    const std::uint32_t head = h->head.load(std::memory_order_acquire);
    auto* slot = ring.slot(head);
    const auto* slot_header = reinterpret_cast<const SlotHeader*>(slot);
    const std::uint8_t* payload = ring.payload(head);
    const std::uint64_t received_ns = now_ns();
    const bool header_ok = slot_header->seq == expected && slot_header->len == ring.slot_size();
    const bool checksum_ok =
        header_ok && fnv1a(payload, slot_header->len) == slot_header->checksum;
    if (header_ok && checksum_ok) {
      verified_ns += now_ns() - slot_header->timestamp_ns;
      stats.verified += 1;
      stats.bytes += slot_header->len;
      latency_us.push_back(static_cast<double>(received_ns - slot_header->timestamp_ns) / 1000.0);
    } else {
      stats.errors += 1;
    }
    h->head.store((head + 1) % cap, std::memory_order_release);
    h->consumed.fetch_add(1, std::memory_order_relaxed);
    sem_post_retry(&h->not_full);
  }
  if (!latency_us.empty()) {
    stats.verified_avg_us = verified_ns / stats.verified / 1000.;
    std::sort(latency_us.begin(), latency_us.end());
    auto pct = [&](double p) {
      const double rank = (p / 100.0) * static_cast<double>(latency_us.size() - 1);
      const std::size_t lo = static_cast<std::size_t>(std::floor(rank));
      const std::size_t hi = static_cast<std::size_t>(std::ceil(rank));
      if (lo == hi) return latency_us[lo];
      const double t = rank - static_cast<double>(lo);
      return latency_us[lo] * (1 - t) + latency_us[hi] * t;
    };
    const double sum = std::accumulate(latency_us.begin(), latency_us.end(), 0.0);
    stats.avg_us = sum / static_cast<double>(latency_us.size());
    stats.p50_us = pct(50);
    stats.p95_us = pct(95);
    stats.p99_us = pct(99);
    stats.max_us = latency_us.back();
  }
  return stats;
}

void write_all(int fd, const void* data, std::size_t size) {
  const auto* ptr = static_cast<const std::uint8_t*>(data);
  while (size > 0) {
    const ssize_t n = ::write(fd, ptr, size);
    if (n < 0 && errno == EINTR) continue;
    if (n <= 0) throw std::runtime_error("pipe write failed");
    ptr += n;
    size -= static_cast<std::size_t>(n);
  }
}

void read_all(int fd, void* data, std::size_t size) {
  auto* ptr = static_cast<std::uint8_t*>(data);
  while (size > 0) {
    const ssize_t n = ::read(fd, ptr, size);
    if (n < 0 && errno == EINTR) continue;
    if (n <= 0) throw std::runtime_error("pipe read failed");
    ptr += n;
    size -= static_cast<std::size_t>(n);
  }
}

int run_bench(const std::string& name, std::uint64_t messages, std::uint32_t size,
              std::uint32_t capacity) {
  SharedRing ring(name, capacity, size);
  int pipefd[2];
  if (::pipe(pipefd) != 0) throw std::runtime_error("pipe failed");

  const auto start = std::chrono::steady_clock::now();
  const pid_t consumer_pid = ::fork();
  if (consumer_pid < 0) throw std::runtime_error("fork consumer failed");
  if (consumer_pid == 0) {
    ::close(pipefd[0]);
    try {
      ConsumerStats stats = consume(ring, messages);
      write_all(pipefd[1], &stats, sizeof(stats));
      ::close(pipefd[1]);
      _exit(0);
    } catch (const std::exception& e) {
      std::cerr << "[consumer] " << e.what() << '\n';
      _exit(1);
    }
  }

  const pid_t producer_pid = ::fork();
  if (producer_pid < 0) throw std::runtime_error("fork producer failed");
  if (producer_pid == 0) {
    ::close(pipefd[0]);
    ::close(pipefd[1]);
    try {
      produce(ring, messages);
      _exit(0);
    } catch (const std::exception& e) {
      std::cerr << "[producer] " << e.what() << '\n';
      _exit(1);
    }
  }

  ::close(pipefd[1]);
  ConsumerStats stats;
  read_all(pipefd[0], &stats, sizeof(stats));
  ::close(pipefd[0]);
  int producer_status = 0;
  int consumer_status = 0;
  ::waitpid(producer_pid, &producer_status, 0);
  ::waitpid(consumer_pid, &consumer_status, 0);
  const double elapsed_ms =
      std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - start).count();
  const std::uint64_t produced = ring.header()->produced.load();
  const std::uint64_t consumed = ring.header()->consumed.load();
  const double mb = static_cast<double>(stats.bytes) / (1024.0 * 1024.0);
  const double mb_per_sec = elapsed_ms > 0 ? mb / (elapsed_ms / 1000.0) : 0.0;
  std::cout << std::fixed << std::setprecision(3) << "[bench] messages=" << messages
            << " size=" << size << " capacity=" << capacity << " elapsed_ms=" << elapsed_ms
            << " produced=" << produced << " consumed=" << consumed
            << " verified=" << stats.verified << " errors=" << stats.errors
            << " throughput_mib_s=" << mb_per_sec << " avg_us=" << stats.avg_us
            << " verified_avg_us=" << stats.verified_avg_us
            << " p50_us=" << stats.p50_us << " p95_us=" << stats.p95_us
            << " p99_us=" << stats.p99_us << " max_us=" << stats.max_us << '\n';
  const bool child_ok = producer_status == 0 && consumer_status == 0;
  return (child_ok && stats.errors == 0 && stats.verified == messages && consumed == messages) ? 0 : 1;
}

}  // namespace

int main(int argc, char** argv) {
  try {
    if (argc < 2 || std::string(argv[1]) != "bench") {
      std::cout << "Usage: shm_ring_ipc bench [--messages N] [--size BYTES] [--capacity N] [--name /name]\n";
      return argc < 2 ? 1 : 0;
    }
    std::uint64_t messages = 100000;
    std::uint32_t size = 4096;
    std::uint32_t capacity = 64;
    std::string name = "/shm_ring_demo_" + std::to_string(::getpid());
    for (int i = 2; i < argc; ++i) {
      const std::string arg = argv[i];
      auto next = [&]() -> std::string {
        if (i + 1 >= argc) throw std::runtime_error("missing value for " + arg);
        return argv[++i];
      };
      if (arg == "--messages") messages = std::stoull(next());
      else if (arg == "--size") size = static_cast<std::uint32_t>(std::stoul(next()));
      else if (arg == "--capacity") capacity = static_cast<std::uint32_t>(std::stoul(next()));
      else if (arg == "--name") name = next();
      else throw std::runtime_error("unknown argument: " + arg);
    }
    if (!messages || messages > 10000000) throw std::runtime_error("messages must be in [1, 10000000]");
    return run_bench(name, messages, size, capacity);
  } catch (const std::exception& error) {
    std::cerr << "fatal: " << error.what() << '\n';
    return 1;
  }
}
