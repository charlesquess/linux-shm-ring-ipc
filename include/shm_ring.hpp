#pragma once

#include <fcntl.h>
#include <semaphore.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <cstdint>
#include <cstring>
#include <stdexcept>
#include <string>

namespace demo {

constexpr std::uint32_t kShmMagic = 0x53484d52;  // "SHMR"
constexpr std::uint32_t kShmVersion = 1;

struct alignas(64) SharedHeader {
  std::uint32_t magic;
  std::uint32_t version;
  std::uint32_t capacity;
  std::uint32_t slot_size;
  std::atomic<std::uint32_t> head;
  std::atomic<std::uint32_t> tail;
  std::atomic<std::uint64_t> produced;
  std::atomic<std::uint64_t> consumed;
  sem_t not_empty;
  sem_t not_full;
};

struct SlotHeader {
  std::uint64_t seq;
  std::uint32_t len;
  std::uint32_t checksum;
  std::uint64_t timestamp_ns;
};

inline std::size_t align_up(std::size_t value, std::size_t alignment) {
  return (value + alignment - 1) / alignment * alignment;
}

inline void sem_wait_retry(sem_t* sem) {
  while (sem_wait(sem) == -1) {
    if (errno == EINTR) continue;
    throw std::runtime_error("sem_wait failed");
  }
}

inline void sem_post_retry(sem_t* sem) {
  while (sem_post(sem) == -1) {
    if (errno == EINTR) continue;
    throw std::runtime_error("sem_post failed");
  }
}

// POSIX shared-memory single-producer / single-consumer ring buffer.
// Slots are fixed-size, cache-line aligned, and carry seq/len/checksum/timestamp metadata.
class SharedRing {
 public:
  SharedRing(const std::string& name, std::uint32_t capacity, std::uint32_t slot_size)
      : name_(name), capacity_(capacity), slot_size_(slot_size) {
    if (capacity_ == 0 || slot_size_ == 0) throw std::runtime_error("capacity/slot_size must be > 0");
    payload_offset_ = align_up(sizeof(SlotHeader), 64);
    stride_ = align_up(payload_offset_ + slot_size_, 64);
    const std::size_t total = align_up(sizeof(SharedHeader), 64) + stride_ * capacity_;
    fd_ = ::shm_open(name_.c_str(), O_CREAT | O_RDWR, 0600);
    if (fd_ < 0) throw std::runtime_error("shm_open failed: " + std::string(std::strerror(errno)));
    if (::ftruncate(fd_, static_cast<off_t>(total)) != 0) {
      ::close(fd_);
      throw std::runtime_error("ftruncate failed: " + std::string(std::strerror(errno)));
    }
    mapping_ = ::mmap(nullptr, total, PROT_READ | PROT_WRITE, MAP_SHARED, fd_, 0);
    if (mapping_ == MAP_FAILED) {
      ::close(fd_);
      throw std::runtime_error("mmap failed: " + std::string(std::strerror(errno)));
    }
    mapping_size_ = total;
    header_ = reinterpret_cast<SharedHeader*>(mapping_);
    // mmap memory is zero-filled; initialize atomics/semaphores explicitly.
    new (header_) SharedHeader();
    header_->magic = kShmMagic;
    header_->version = kShmVersion;
    header_->capacity = capacity_;
    header_->slot_size = slot_size_;
    header_->head.store(0, std::memory_order_relaxed);
    header_->tail.store(0, std::memory_order_relaxed);
    header_->produced.store(0, std::memory_order_relaxed);
    header_->consumed.store(0, std::memory_order_relaxed);
    if (::sem_init(&header_->not_empty, 1, 0) != 0) throw std::runtime_error("sem_init(not_empty) failed");
    if (::sem_init(&header_->not_full, 1, capacity_) != 0) throw std::runtime_error("sem_init(not_full) failed");
    slots_base_ = reinterpret_cast<std::uint8_t*>(header_) + align_up(sizeof(SharedHeader), 64);
  }

  ~SharedRing() {
    if (mapping_ != MAP_FAILED && mapping_ != nullptr) {
      ::munmap(mapping_, mapping_size_);
      mapping_ = nullptr;
    }
    if (fd_ >= 0) {
      ::close(fd_);
      fd_ = -1;
    }
  }

  SharedRing(const SharedRing&) = delete;
  SharedRing& operator=(const SharedRing&) = delete;

  SharedHeader* header() const { return header_; }
  std::uint8_t* slot(std::uint32_t index) const {
    return slots_base_ + static_cast<std::size_t>(index) * stride_;
  }
  std::uint8_t* payload(std::uint32_t index) const { return slot(index) + payload_offset_; }
  std::uint32_t payload_offset() const { return static_cast<std::uint32_t>(payload_offset_); }
  std::uint32_t capacity() const { return capacity_; }
  std::uint32_t slot_size() const { return slot_size_; }
  const std::string& name() const { return name_; }

  void unlink() { ::shm_unlink(name_.c_str()); }

 private:
  std::string name_;
  std::uint32_t capacity_;
  std::uint32_t slot_size_;
  std::size_t payload_offset_ = 0;
  std::size_t stride_ = 0;
  int fd_ = -1;
  void* mapping_ = nullptr;
  std::size_t mapping_size_ = 0;
  SharedHeader* header_ = nullptr;
  std::uint8_t* slots_base_ = nullptr;
};

inline std::uint32_t fnv1a(const std::uint8_t* data, std::size_t len) {
  std::uint32_t hash = 2166136261u;
  for (std::size_t i = 0; i < len; ++i) {
    hash ^= data[i];
    hash *= 16777619u;
  }
  return hash;
}

inline std::uint64_t now_ns() {
  timespec ts{};
  clock_gettime(CLOCK_MONOTONIC, &ts);
  return static_cast<std::uint64_t>(ts.tv_sec) * 1000000000ull + static_cast<std::uint64_t>(ts.tv_nsec);
}

}  // namespace demo
