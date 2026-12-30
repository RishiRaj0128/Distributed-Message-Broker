# Failure Tests: Verification Commands & Assertion Invariants

This document details the exact execution commands and verification assertions for the three headline resilience claims of the Distributed Message Broker.

---

## 1. 50 Consecutive Failure Cycles With Zero Data Loss

- **Test Suite**: `com.broker.election.TimedRealFailoverStressTest`
- **Test Method**: `test50PlusSimulatedBrokerFailureCyclesZeroLoss`
- **Execution Command**:
  ```bash
  mvn test -Dtest=TimedRealFailoverStressTest#test50PlusSimulatedBrokerFailureCyclesZeroLoss
  ```

### What The Assertion Checks
1. Runs a loop of 50 deterministic failure cycles across a 3-node in-memory cluster (`node-1`, `node-2`, `node-3`, replication factor 3; `Random rng = new Random(42)` is declared on line 132 but unused).
2. During each cycle:
   - Produces an acknowledged record (`PAYMENT_TX_CYCLE_<cycle>`) under `AckMode.QUORUM_ISR`.
   - Marks an active node `NodeStatus.DEAD` in memory (alternating between current leader and first follower via `controller.simulateNodeFailure`).
   - If the leader was marked dead, `LeaderElector` promotes a new leader with the highest Log End Offset (Max-LEO) from the alive ISR set; asserts `newLeader != null` and `newLeader != victimBrokerId`.
   - **Simulated recovery done by the test code (not broker code)**: the test flips `victimNode.setStatus(NodeStatus.ALIVE)`, calls `recordHeartbeat()`, copies missing messages from `newLeaderLog` to `victimLog`, and manually calls `isrTracker.recordReplicaFetch(...)` and `isrTracker.evaluateIsr(...)`.
3. Final assertions read the **current leader's in-memory `CommitLog`** (`replicationManager.getBrokerPartitionLog(finalLeader, "stress-payments", 0)`), not just a list kept by the test, and compare it against the test's `acknowledgedPayloads` list:
   - `assertThat(allCommittedMessages).hasSize(50)`: Exactly 50 messages in the final leader's log.
   - For every index `i` from 0 to 49:
     - `assertThat(msg.getPayloadAsString()).isEqualTo(acknowledgedPayloads.get(i))`: Exact payload match.
     - `assertThat(msg.getOffset()).isEqualTo((long) i)`: Contiguous offsets `0..49`.
   - *Note*: The test does not assert the contents of the two non-leader replicas' logs or `partition.getHighWatermark()` after the loop, nor does it assert `committed.getOffset()` returned by `producer.send(...)` on each iteration.

### Observed Result
- **PASSED** — `Tests run: 1, Failures: 0, Errors: 0, Skipped: 0`, test time `0.228 s` (Maven total `2.483 s`), JDK `25+37-LTS-3491` (targeting Java 21), UTC `2026-12-30 13:29:03Z` → `13:29:08Z`, exit code `0`.
- Raw output: [`docs/evidence/02-50-failure-cycles.txt`](evidence/02-50-failure-cycles.txt) (also included in [`docs/evidence/01-full-test-suite.txt`](evidence/01-full-test-suite.txt)).

---

## 2. Real Wall-Clock Heartbeat Failure Detection (500 ms Timeout)

- **Test Suite**: `com.broker.election.TimedRealFailoverStressTest`
- **Test Method**: `testRealClockHeartbeatFailoverTiming`
- **Execution Command**:
  ```bash
  mvn test -Dtest=TimedRealFailoverStressTest#testRealClockHeartbeatFailoverTiming
  ```

### What The Assertion Checks
1. Initializes `ClusterController` with a real background `ScheduledExecutorService` running periodic health sweeps every `50 ms`, configured with `heartbeatTimeoutMs = 500L`.
2. Broker `b-1` abruptly halts heartbeating while a background thread keeps `b-2` alive (`b2.recordHeartbeat()`).
3. `controller.awaitFailover("timed-stream", 0, "b-1", 3000L)` blocks on the wall-clock until the background thread detects silence, marks `b-1` dead, and elects `b-2`.
4. Assertions verified:
   - `assertThat(liveP0.getLeaderId()).isEqualTo("b-2")`: Verifies new leader was promoted by the background scheduler.
   - `assertThat(elapsedMs).isGreaterThanOrEqualTo(450L)`: Proves failover waited for genuine heartbeat expiration rather than triggering an instantaneous in-memory short-circuit.
   - `assertThat(elapsedMs).isLessThan(1500L)`: Proves failover completed within the bounded detection envelope:
     $$\text{Failover Window} = \text{Heartbeat Timeout (500 ms)} + \text{Sweep Resolution (50 ms)} + \text{Election + Polling Overhead}$$

### Observed Result
- **PASSED** — Single-test run measured **`536 ms`** (`Tests run: 1, Failures: 0, Errors: 0, Skipped: 0`, test time `0.737 s`, Maven total `2.860 s`, JDK `25+37-LTS-3491`, UTC `2026-12-30 13:29:08Z` → `13:29:13Z`, exit code `0`). Raw output: [`docs/evidence/03-wall-clock-failover.txt`](evidence/03-wall-clock-failover.txt).
- In the full suite run just prior (`2026-12-30 13:28:53Z`), the same test measured **`560 ms`** ([`docs/evidence/01-full-test-suite.txt`](evidence/01-full-test-suite.txt)). Both are single-run measurements within the `450 ms <= elapsedMs < 1500 ms` assertion window (not an average or SLA).

---

## 3. Split-Brain Prevention: Minority Leader Step-Down

- **Test Suite**: `com.broker.chaos.ChaosFailureTest`
- **Test Method**: `testNetworkPartitionPreventsSplitBrain`
- **Execution Command**:
  ```bash
  mvn test -Dtest=ChaosFailureTest#testNetworkPartitionPreventsSplitBrain
  ```

### What The Assertion Checks
1. A 5-node cluster (`b-1` through `b-5`) is partitioned into two isolated components:
   - **Side A (Majority)**: `{b-1, b-2, b-3}` (3 nodes)
   - **Side B (Minority)**: `{b-4, b-5}` (2 nodes)
2. Broker `b-5` on minority Side B is initially leader for `critical-payments-p0`.
3. When `verifyLeaderQuorum()` is invoked on Side B:
   - Reachable node count is 2, which is strictly less than majority threshold ($\lfloor 5/2 \rfloor + 1 = 3$).
   - `assertThat(b5HasQuorum).isFalse()`: Confirms minority leader detects quorum loss.
   - `assertThat(p0.getLeaderId()).isNull()`: Confirms minority leader immediately vacates leadership, preventing divergent writes.
4. Concurrently, Side A evaluates quorum reachability:
   - Reachable node count is 3 ($3 \ge 3$).
   - `assertThat(sideAHasQuorum).isTrue()`: Majority side satisfies quorum.
   - `p0.setLeaderId("b-1")`: Side A successfully promotes new leader `b-1`.
   - `assertThat(b1HasQuorum).isTrue()`: Validates that only the majority partition holds an active leader.

### Observed Result
- **PASSED** — `Tests run: 1, Failures: 0, Errors: 0, Skipped: 0`, test time `0.138 s` (Maven total `2.271 s`), JDK `25+37-LTS-3491`, UTC `2026-12-30 13:29:13Z` → `13:29:18Z`, exit code `0`.
- Key log lines:
  - `SPLIT-BRAIN GUARD: Leader b-5 for critical-payments-p0 has lost quorum (reachable 2 < required 3). Stepping down!`
  - `Broker b-1 quorum check: reachable=3/5, majorityThreshold=3, quorumReached=true`
- Raw output: [`docs/evidence/04-split-brain-step-down.txt`](evidence/04-split-brain-step-down.txt).

*(Note: Full 32-test suite run is saved in [`docs/evidence/01-full-test-suite.txt`](evidence/01-full-test-suite.txt): `32` run, `0` failures, `0` errors, `0` skipped in `7.362 s` — `2` real loopback TCP socket tests in `RealSocketNetworkingTest` and `30` in-memory tests.)*
