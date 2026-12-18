# Linux Shared-Memory Ring Buffer IPC

A small Linux C++17 systems demo: **two processes** exchange numbered payloads through a POSIX shared-memory ring buffer, using process-shared semaphores for backpressure and sequence/checksum validation.

## What it demonstrates

- POSIX shared memory: `shm_open` + `ftruncate` + `mmap`
- `fork()` producer/consumer processes sharing one mapped ring
- Process-shared semaphores (`sem_init(..., pshared=1, ...)`) for `not_empty` / `not_full`
- Cache-line aligned fixed-size slots with `seq`, `len`, `checksum`, `timestamp_ns`
- Acquire/release atomics for ring head/tail publication
- Payload checksum validation and end-to-end latency measurement (`CLOCK_MONOTONIC`)
- Throughput / p50 / p95 / p99 / max latency benchmark

> Status: personal systems demo / prototype, not a production transport.

## Layout

```text
SharedHeader (64-byte aligned)
  magic / version / capacity / slot_size
  head, tail, produced, consumed
  sem_t not_empty, sem_t not_full

Slot[0..capacity-1]
  SlotHeader: seq, len, checksum, timestamp_ns
  padding to 64-byte aligned payload area
  payload[slot_size]
```

Key file: `include/shm_ring.hpp` (mapping/layout/checksum/clock helpers) and `src/main.cpp` (forked benchmark producer/consumer + percentile stats).

## Build and test

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
ctest --test-dir build --output-on-failure
```

Tested in WSL2 Ubuntu 22.04, GCC 11.4 (x86_64).

## Run benchmark

```bash
./build/shm_ring_ipc bench --messages 200000 --size 4096 --capacity 64
./build/shm_ring_ipc bench --messages 200000 --size 1024 --capacity 64
./build/shm_ring_ipc bench --messages 100000 --size 65536 --capacity 32
```

Measured results (WSL2 Ubuntu 22.04, GCC 11.4):

```text
size=4096 capacity=64 :
messages=200000 produced=200000 consumed=200000 verified=200000 errors=0
elapsed_ms=999.361 throughput_mb_s=781.749
avg_us=10.963 p50_us=3.051 p95_us=55.578 p99_us=145.562 max_us=243.738

size=1024 capacity=64 :
messages=200000 verified=200000 errors=0 elapsed_ms=293.414 throughput_mb_s=665.656
avg_us=4.851 p50_us=2.381 p95_us=14.028 p99_us=50.897 max_us=221.556

size=65536 capacity=32 :
messages=100000 verified=100000 errors=0 elapsed_ms=7096.481 throughput_mb_s=880.718
avg_us=20.323 p50_us=13.485 p95_us=62.717 p99_us=162.468 max_us=539.151
```

## RK3588 aarch64 actual run (2026-12-18)

Built and ran on `ok3588` (RK3588, Ubuntu 22.04.5 aarch64, Linux 6.1.84, 16 GB RAM, GCC 11.4):

```text
size=4096 capacity=64 :
messages=200000 produced=200000 consumed=200000 verified=200000 errors=0
elapsed_ms=1996.672 throughput_mb_s=391.276
avg_us=2.324 p50_us=2.331 p95_us=2.331 p99_us=2.622 max_us=255.246

size=1024 capacity=64 :
messages=200000 verified=200000 errors=0 elapsed_ms=565.398 throughput_mb_s=345.442
avg_us=1.357 p50_us=0.875 p95_us=2.331 p99_us=2.332 max_us=19.522

size=65536 capacity=32 :
messages=100000 verified=100000 errors=0 elapsed_ms=14326.257 throughput_mb_s=436.262
avg_us=2.483 p50_us=2.332 p95_us=2.623 p99_us=3.206 max_us=629.742
```

RK3588 throughput is lower than the WSL2 x86_64 run (~780-880 MB/s vs ~345-436 MB/s), consistent with big.LITTLE scheduling, ARM memory/cache characteristics and cross-process semaphore overhead in this prototype; all messages passed seq/checksum verification.

## Design notes / limitations

- Single producer / single consumer; each slot is fixed-size and copied into shared memory (not true zero-copy).
- `sem_wait`/`sem_post` provide cross-process synchronization; head/tail atomics use acquire/release ordering for ring publication.
- The consumer records timestamp latency on receipt, so the numbers include scheduling jitter and payload copy/checksum time in the consumer process.
- No crash recovery, dynamic resize, or multi-producer support; those would be the next production-hardening steps.
- `sem_init` objects live in mapped shared memory; benchmark creates a unique `/shm_ring_demo_<pid>` and unlinks it at exit.
