# A shared-memory ring between two Linux processes

The producer fills a slot in place, computes FNV-1a, timestamps the slot and
posts `not_empty`. The consumer reads the timestamp, checks the sequence,
length and checksum, then posts `not_full`. That last post is what makes it
safe to reuse a slot. Each cursor has one writer; the two process-shared
semaphores provide the handoff.

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
ctest --test-dir build --output-on-failure
./build/shm_ring_ipc bench --messages 200000 --size 4096 --capacity 64
```

Without CMake: `g++ -O2 -std=c++17 -pthread -Iinclude src/main.cpp -lrt -o ipc`.

## What does a 2.33 µs median leave out?

One run on each platform, GCC 11.4, 200,000 verified messages and zero
errors per run. The 64-slot ring holds 256 KiB of payload.

| Platform | MiB/s | Receipt p50 (µs) | Receipt p99 (µs) | Mean receipt (µs) | Mean verified (µs) |
|---|---:|---:|---:|---:|---:|
| RK3588 ARM64 | 414.79 | 2.33 | 132.11 | 8.22 | 13.73 |
| WSL2 x86-64 | 805.54 | 3.08 | 153.59 | 11.96 | 15.32 |

`avg_us` and the percentiles stop **before** the consumer hashes the payload.
`verified_avg_us` stops after validation. Subtracting the means gives about
5.51 µs on the board for validation and the extra clock read. Neither clock
starts until the producer has written and checksummed the message.

`throughput_mib_s` divides verified bytes by the parent's wall time from
before `fork` through child exit, including payload generation, both hashes
and percentile sorting. A lower receipt median can coexist with lower throughput.

The parent creates an exclusive POSIX object and immediately unlinks its
name. Both children inherit the mapping. `--name` doesn't let a third process
attach. A child that exits while holding a slot can strand its peer; there
is no crash recovery.
