# Verification report, 2026-11-28

Branch `engineering/verification-hardening`, based on `main` at `ccb7c14`. Apple M3, 8 cores, 16 GB, macOS 27.2.1,
Apple clang 21.0.0, CMake 4.5.1, Ninja 1.13.2, Docker 29.9.3.

## Results

| Check | Result |
| --- | --- |
| Baseline `ccb7c14`, fresh `RelWithDebInfo` build, CTest | 118 of 118 passed |
| Baseline, AddressSanitizer and UBSan | 118 of 118 passed. Leak detection is not available with Apple clang. |
| Baseline, ThreadSanitizer (`-O0`) | 117 passed; the stress test exceeded the 300 s limit |
| After the consistency fixes, ThreadSanitizer (`-O1`), whole suite | 128 of 128 passed, no race reports |
| Final C++ code, CTest | 132 of 132 passed. The network and recovery fixes came after the ThreadSanitizer run; AddressSanitizer was not rerun after any fix. |
| `smokeTest.sh`, `reliabilityTest.sh` (before the fixes) | Pass |
| `composeSmokeTest.sh`, ten containers | Pass |
| `networkFaultTest.sh`: isolation, 15% loss, 80 ms latency, one broken link | Pass |
| Python gateway and exporter tests | 7 of 7 passed |
| Integration unit tests (shared, HDFS with a fake server, Cassandra spool) | Pass |
| 100 MiB create benchmark | [benchmarks.md](../benchmarks.md): historical median improvement reproduced, no regression measured |

The Docker tests ran on a machine that was also running another project's benchmarks.

## Defects found and fixed

Each C++ and integration defect was reproduced by a failing test first.

1. A retried `DEGRADED` append answered `OK` with one replica holding it.
2. A client's read could omit an append it had been acknowledged.
3. One operation stored with two orderings never converged.
4. A replica missing the file's base served a fragment as a successful read.
5. A hand-off could delete an operation that arrived while it ran.
6. A trickling TLS handshake blocked the accept thread.
7. A control request could declare a payload of up to 8 GiB.
8. Dialing failed for descriptors at or above `FD_SETSIZE`.
9. Startup recovery deleted the segments behind a damaged manifest.
10. The index spool and transfer journal lost the record written after a torn line.

Also changed: the gateway token is compared in constant time, and the Compose ports are published on loopback only.

## GitHub Actions on Linux

Pull request [#2](https://github.com/sushildalavi/aegisfs/pull/2), commit `f288ec4`, all seven jobs passed:

| Job | Result |
| --- | --- |
| Build and test | 132 of 132 CTest, smoke and reliability scripts, 7 Python extension tests |
| AddressSanitizer and UBSan | 132 of 132 CTest |
| ThreadSanitizer | The membership, concurrency and consistency binaries, 20 tests |
| Docker Compose | Ten-node smoke test and network-fault test |
| Cassandra | 113 unit tests and 30 live tests, in both the plaintext (7 skipped) and the TLS and password phase (2 skipped) |
| HDFS | 84 unit tests, 20 live tests and the killed-DataNode scenario |
| Integration unit tests | Pass |

## Not verified

- ThreadSanitizer over the whole suite on the final code. The full-suite run predates the network and recovery fixes.
- AddressSanitizer on macOS after the fixes. The Linux run above covers the final code.
- Separate physical machines.

## Known limitations

See [the consistency contract](../architecture.md#consistency-contract) and [SECURITY.md](../../SECURITY.md).
