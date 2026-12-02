# Worker benchmarks

Measured on 2 December 2026 on Windows 11 with an AMD Ryzen 7 6800HS, 16 logical processors and 15.3 GiB host RAM. Docker Desktop's Linux engine reported 16 CPUs and 7.39 GiB RAM. Java used a portable Temurin 25.0.5.1 JDK on the host. Testcontainers ran PostgreSQL 16.11 in Docker.

## Throughput and latency

| Handler | Workers | Three runs (jobs/s) | Median jobs/s | Claim p50 (ms) | Claim p95 (ms) | Duplicate calls |
| --- | ---: | --- | ---: | ---: | ---: | ---: |
| noop | 1 | 470.78, 490.58, 480.18 | 480.18 | 0.460 | 0.705 | 0 |
| noop | 2 | 902.97, 905.36, 881.28 | 902.97 | 0.483 | 0.661 | 0 |
| noop | 4 | 1489.55, 1614.34, 1659.57 | 1614.34 | 0.527 | 0.758 | 0 |
| noop | 8 | 2464.54, 2495.15, 2457.86 | 2464.54 | 0.699 | 0.895 | 0 |
| sleep(20 ms) | 1 | 41.82, 41.86, 41.84 | 41.84 | 0.562 | 0.702 | 0 |
| sleep(20 ms) | 2 | 83.81, 83.79, 78.67 | 83.79 | 0.532 | 0.638 | 0 |
| sleep(20 ms) | 4 | 130.53, 130.64, 130.06 | 130.53 | 0.637 | 0.865 | 0 |
| sleep(20 ms) | 8 | 268.88, 264.66, 258.11 | 264.66 | 0.738 | 0.966 | 0 |

Each cell used 20,000 jobs and three sequential runs. Workers were independent single-threaded Forge runtimes in the same JVM against one PostgreSQL instance. Each handler inserted an invocation in a duplicate-permitting ledger. The noop workload did no additional work. The sleep workload also waited 20 ms per invocation. All completed runs checked for exactly 20,000 ledger entries, distinct job IDs and successful jobs.

Throughput covers bulk submission through observation of the last committed success, polled every 100 ms. Claim latency measures the successful repository call within the claim transaction and excludes its subsequent commit. The table gives the median of the three throughputs and the median of the three per-run latency percentiles. No warm-up runs were discarded. These laptop measurements include JDBC, Docker and ledger overhead and describe relative scaling on this machine.

Run `./mvnw -Pbench test` (Windows: `.\mvnw.cmd -Pbench test`). The normal regression suite excludes the benchmark tag. Each measured run prints a `FORGE_BENCH` line. The same profile checks the [claim plan with 100,000 ready rows](explain-claim.md).

## Process termination

Run `sh scripts/kill-test.sh` or `.\scripts\kill-test.ps1` with Docker Compose and Python 3. Each starts an isolated Compose project on ephemeral loopback ports. The test submits 200 sleep jobs, observes live ownership by two distinct JVMs, then sends SIGKILL to one worker container. It validates every job ID and checks expiry and success history on redelivery. Its temporary volume is removed afterward.

With the headless worker profile, the surviving JVM completed all 200 jobs, including four redeliveries. The first successful redelivery was observed 33.327 s after SIGKILL and the batch drained in 34.121 s. The lease was 30 s, the sweeper interval 5 s and the observation interval 250 ms. These are elapsed observations from one run, including detection, rescheduling and handler execution.
