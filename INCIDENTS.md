# Post-Mortem Incident Log: Distributed Message Broker Chaos & Resilience Engineering

> **Context**: This document records three **synthetic, in-process simulated failure scenarios** executed by the JUnit 5 test suite (not production outages or multi-process cluster incidents). Logs are in memory inside a single JVM, and crash, partition, and replica catch-up steps are simulated by the test harness.

---

## Incident 1: Asymmetric Network Partition & Split-Brain Prevention (CAP Theorem Tradeoff)

### The Failure Induced
- **Scenario**: A 5-broker cluster (`b-1`, `b-2`, `b-3`, `b-4`, `b-5`) experienced an asymmetric network partition isolating the network into two disconnected components:
  - **Component A (Majority Quorum)**: `{b-1, b-2, b-3}` (3 nodes)
  - **Component B (Minority Partition)**: `{b-4, b-5}` (2 nodes)
- **Observed Behavior Without Guard**:
  - The previous partition leader residing in Component B (`b-5`) continued accepting producer writes without awareness of the partition.
  - Concurrently, Component A elected a new leader (`b-1`), which also accepted writes.
  - **Split-Brain Risk**: Two leaders concurrently diverging partition logs at the same offset corrupts transaction ordering and breaks linearizability.

### Root Cause
In asynchronous networks, an isolated leader cannot distinguish between follower node failure and network partition silence. Without strict majority quorum fencing, an isolated leader continues writing un-replicated records, violating linearizability.

### The Engineering Defense
1. **Majority Quorum Fencing via `NetworkPartitionGuard`**:
   - Before acknowledging any write or claiming leadership, a broker verifies connectivity to a strict majority quorum of partition replicas:
     $$\text{Quorum} = \left\lfloor \frac{N}{2} \right\rfloor + 1$$
     For $N = 5$, $\text{Quorum} = 3$.
   - When `b-5` tests quorum reachability, it finds only 2 reachable nodes ($2 < 3$). It immediately yields leadership and sets `partition.leaderId = null`.
2. **Deterministic Failover on Majority Side**:
   - Component A possesses 3 reachable nodes ($3 \ge 3$), successfully meets quorum, increments the partition leader epoch, and elects a new leader with zero split-brain risk.
3. **Automated Verification**:
   - Validated in [`ChaosFailureTest.java:testNetworkPartitionPreventsSplitBrain`](file:///d:/Distributed%20Message%20Broker/src/test/java/com/broker/chaos/ChaosFailureTest.java).

---

## Incident 2: Follower Replication Lag & In-Sync Replica (ISR) Degradation Under Ingress Spike

### The Failure Induced
- **Scenario**: Under an ingress write burst on topic `payments-events-p0`, follower broker `b-2` experienced severe GC pauses / disk I/O throttling, causing its replication log offset to fall 8 offsets behind leader `b-1` (threshold = 5).
- **Observed Behavior Without Fix**:
  - The lagging follower remained in the ISR set.
  - When the leader crashed, the lagging follower was elected leader and overwrote 8 committed payment transactions with subsequent producer writes, losing financial ledger entries.

### Root Cause
Treating statically configured replica lists as election candidates without tracking replication freshness introduces stale leaders that truncate committed history during failovers.

### The Engineering Defense
1. **Dynamic ISR Tracking via `IsrTracker`**:
   - Tracks replication offset lag $\Delta_{\text{offset}} = \text{LEO}_{\text{leader}} - \text{LEO}_{\text{follower}}$ and time delta $\Delta t$ since last fetch.
   - If $\Delta_{\text{offset}} > 5$ or $\Delta t > 2000\,\text{ms}$, the follower is immediately expelled from the ISR.
2. **Under-Replicated Partition Metric (Unit-Tested Only)**:
   - Expulsion causes `broker_under_replicated_partitions` to report `1` inside `BrokerMetrics` (verified in `ObservabilityMetricsTest`). `BrokerMetrics` is **not** wired into `BrokerNodeMain` or exposed over HTTP, so no live Prometheus scraping or Grafana alerting occurs on a running broker.
3. **ISR Re-Admission (When Catch-Up Is Driven Externally)**:
   - Once a caller updates the follower's offset via `recordReplicaFetch` and calls `evaluateIsr`, `IsrTracker` re-admits the replica to the ISR. The broker does **not** implement automatic background replica catch-up or resynchronization.
4. **Automated Verification**:
   - Validated in [`ReplicationTest.java:testLaggingFollowerExpulsionFromIsr`](file:///d:/Distributed%20Message%20Broker/src/test/java/com/broker/replication/ReplicationTest.java) and [`ObservabilityMetricsTest.java:testUnderReplicatedPartitionsGauge`](file:///d:/Distributed%20Message%20Broker/src/test/java/com/broker/metrics/ObservabilityMetricsTest.java).

---

## Incident 3: Mid-Stream Leader Crash With Zero Acknowledged Data Loss

### The Failure Induced
- **Scenario**: A simulated leader node (`b-1`) was marked `NodeStatus.DEAD` via `ClusterController.simulateNodeFailure` (in-memory crash simulation, not an OS `SIGKILL`) mid-write-stream.
- **Observed Behavior Without Fix**:
  - In-flight writes failed permanently with unhandled connection errors.
  - Consumers hung indefinitely waiting on the dead leader.
  - Data committed under `ack=all` was orphaned or unreadable.

### Root Cause
Client producers and consumers maintained hardcoded broker connections rather than dynamic cluster topology discovery, lacking failover discovery protocols.

### The Engineering Defense
1. **Highest-LEO Leader Election via `LeaderElector`**:
   - Evaluates remaining alive members strictly within the In-Sync Replica (ISR) set.
   - The candidate with the highest replicated log end offset (LEO) is promoted, ensuring that under quorum writes an alive ISR candidate holds all acknowledged records in the simulated cluster.
2. **Dynamic Metadata Discovery (`MetadataService`)**:
   - Clients query `getPartitionMetadata(topic, partitionId)` to discover the promoted leader and epoch upon encountering connection errors.
3. **Real Wall-Clock Failure Detection (`ClusterController`)**:
   - Failure detection is decoupled from synchronous invocation: a background `ScheduledExecutorService` monitors node heartbeats at a fixed sweep resolution.
   - Synchronous election in `ChaosFailureTest` asserts `< 50 ms` (actual ms is not printed). End-to-end wall-clock detection in `TimedRealFailoverStressTest` uses a `500 ms` heartbeat timeout and `50 ms` sweep interval (assertion window `450 ms <= elapsed < 1500 ms`; see `docs/evidence/` for recorded runs).
4. **Simulated Verification Across 50 Cycles**:
   - Executed 50 deterministic leader/follower crash-and-recovery iterations in `TimedRealFailoverStressTest.java` with 0 lost acknowledged messages in the final leader's in-memory `CommitLog`.
   - **Important limitation**: Node recovery, log catch-up copying, `recordReplicaFetch`, and `evaluateIsr` are performed by the **test code**, not by broker code.
5. **Automated Verification**:
   - Validated in [`LeaderElectionTest.java`](file:///d:/Distributed%20Message%20Broker/src/test/java/com/broker/election/LeaderElectionTest.java) and [`TimedRealFailoverStressTest.java`](file:///d:/Distributed%20Message%20Broker/src/test/java/com/broker/election/TimedRealFailoverStressTest.java).
