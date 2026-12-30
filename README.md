# Distributed Message Broker — Simulated Multi-Zone Replication & Failover Engine

[![CI](https://github.com/RishiRaj0128/Distributed-Message-Broker/actions/workflows/ci.yml/badge.svg)](https://github.com/RishiRaj0128/Distributed-Message-Broker/actions/workflows/ci.yml)
[![Java 21](https://img.shields.io/badge/Java-21-orange.svg?style=for-the-badge&logo=openjdk)](https://www.oracle.com/java/)
[![Maven 3.9](https://img.shields.io/badge/Maven-3.9.9-C71A36.svg?style=for-the-badge&logo=apachemaven)](https://maven.apache.org/)
[![JUnit 5](https://img.shields.io/badge/JUnit-5.10.2-25A162.svg?style=for-the-badge&logo=junit5)](https://junit.org/junit5/)
[![TCP Sockets](https://img.shields.io/badge/Networking-TCP%20Socket%20Wire%20Protocol-blue.svg?style=for-the-badge)](src/main/java/com/broker/net/)
[![Micrometer](https://img.shields.io/badge/Metrics-Micrometer%20(Unit%20Tested)-E6522C.svg?style=for-the-badge&logo=prometheus)](src/main/java/com/broker/metrics/BrokerMetrics.java)
[![Grafana](https://img.shields.io/badge/Grafana-Dashboard%20Template-F46800.svg?style=for-the-badge&logo=grafana)](dashboards/grafana-broker-overview.json)
[![License](https://img.shields.io/badge/License-MIT-green.svg?style=for-the-badge)](LICENSE)

> **Honest Scope**: This repository is an **in-memory, single-JVM Kafka-style message broker simulator** with a real loopback TCP client-to-broker protocol. Commit logs live in heap (`ArrayList<Message>`), replication runs inside one JVM (`ConcurrentHashMap`), and crash, partition, and multi-zone tests are simulated. Separate `BrokerNodeMain` processes do **not** form a cluster over TCP, and `BrokerMetrics` is **not** exposed over HTTP by a running broker.

---

## 📑 Table of Contents
1. [Executive Summary](#-executive-summary)
2. [Architectural Overview & Core Components](#-architectural-overview--core-components)
3. [Two-Tier Execution Model: In-Process Consensus & Real TCP Networking](#-two-tier-execution-model-in-process-consensus--real-tcp-networking)
4. [Deep-Dive Design Diagrams (Mermaid.js)](#-deep-dive-design-diagrams-mermaidjs)
   - [4.1 Simulated Multi-Zone Replication & Quorum ACK Lifecycle](#31-simulated-multi-zone-replication--quorum-ack-lifecycle)
   - [4.2 Dynamic In-Sync Replica (ISR) State Machine](#42-dynamic-in-sync-replica-isr-state-machine)
   - [4.3 Partition Failover & Zero-Loss Leader Election](#43-partition-failover--zero-loss-leader-election)
   - [4.4 Declarative Infrastructure DSL Reconciliation Loop](#44-declarative-infrastructure-dsl-reconciliation-loop)
5. [Cross-Project Idempotency & Delivery Semantics](#-cross-project-idempotency--delivery-semantics)
6. [Infrastructure DSL for Unified Topology Management](#-infrastructure-dsl-for-unified-topology-management)
7. [Backpressure & Flow Control](#-backpressure--flow-control)
8. [Observability & Prometheus / Grafana Dashboard](#-observability--prometheus--grafana-dashboard)
9. [Chaos Testing, Real Wall-Clock Timers & Split-Brain Invariant Proofs](#-chaos-testing-real-wall-clock-timers--split-brain-invariant-proofs)
10. [CAP Theorem Tradeoff Analysis: Broker vs. Payment Engine](#-cap-theorem-tradeoff-analysis-broker-vs-payment-engine)
11. [Defensible Interview & Resume Bullets (Simulated In-Process Model)](#-defensible-interview--resume-bullets-simulated-in-process-model)
12. [Simplifications Relative to Apache Kafka & Raft](#-simplifications-relative-to-apache-kafka--raft)
13. [Build & Automated Test Suite Execution](#-build--automated-test-suite-execution)
14. [Run in Docker (Single-Node Container)](#-run-in-docker-single-node-container)
15. [Run the Failure Tests](#-run-the-failure-tests)

---

## 🎯 Executive Summary

The **Distributed Message Broker** is an **in-memory, single-JVM Kafka-style simulator** built in Java 21 to demonstrate core reliability patterns: **quorum-based ISR replication**, **dynamic In-Sync Replica (ISR) tracking**, **highest-LEO leader election**, **declarative YAML topology reconciliation**, **simulated multi-zone placement**, **idempotent producers/consumers**, and a **real loopback TCP client↔broker protocol**.

### Verified Key Properties (Simulator)
- **Consistency Modes**: Configurable simulated ack modes (`LEADER_ONLY`, `QUORUM_ISR`, `ALL_ISR`).
- **Failover Timing (Test Harness)**: Synchronous election test asserts `< 50 ms` (actual ms not printed); real-clock `ScheduledExecutorService` test (`500 ms` timeout + `50 ms` sweep) asserts `450 ms <= elapsed < 1500 ms`. See [`docs/failure-tests.md`](docs/failure-tests.md) and `docs/evidence/` for recorded single-run measurements.
- **Simulated 50-Cycle Crash Test**: `0` lost acknowledged records in the final leader's in-memory `CommitLog` across `50` deterministic crash cycles (recovery/catch-up is performed by the test code, not by broker code).
- **Simulated Split-Brain Guard**: Majority quorum check (`floor(N/2)+1`) forces an isolated minority leader in `ChaosFailureTest` to set `leaderId = null`.
- **Availability / SLA**: **Not measured** — there is no persistent storage, multi-process cluster, or production uptime run.

---

## 🧱 Architectural Overview & Core Components

```
+---------------------------------------------------------------------------------------------------+
|                                  DECLARATIVE INFRASTRUCTURE DSL                                   |
|                                     (specs/topology-cluster.yaml)                                  |
|                                                  |                                                |
|                                       [TopologyReconciler]                                        |
|                          (Diffs Declared vs Actual live cluster state)                           |
+--------------------------------------------------+------------------------------------------------+
                                                   |
           +---------------------------------------+---------------------------------------+
           |                                                                               |
+----------v--------------------+   +------------------------------------+   +-------------v---------------------+
|        Broker Node 01         |   |           Broker Node 02           |   |           Broker Node 03          |
|    Zone: ap-south-1a-mumbai   |   |      Zone: ap-south-1b-bangalore   |   |     Zone: ap-south-1c-delhi-edge  |
|                               |   |                                    |   |                                   |
|  [Leader: payments-0]         |   |  [Follower: payments-0]            |   |  [Follower: payments-0]           |
|  - CommitLog (LEO = 10)       |   |  - CommitLog (LEO = 10)            |   |  - CommitLog (LEO = 9)            |
|  - HighWatermark = 10         |   |  - Status: IN_SYNC (ISR)           |   |  - Status: IN_SYNC (ISR)          |
|  - [IsrTracker]               |   |                                    |   |                                   |
|  - [ReplicationManager]       |   |                                    |   |                                   |
+---------------+---------------+   +-----------------+------------------+   +--------------+--------------------+
                ^                                     ^                                     ^
                |                                     |                                     |
                +------------------- [Replication Quorum / Heartbeat Bus] ------------------+
                                                      |
                                       +--------------v---------------+
                                       |       [ClusterController]    |
                                       |  - Heartbeat failure detect  |
                                       |  - [LeaderElector] (Max LEO) |
                                       |  - [NetworkPartitionGuard]   |
                                       |  - In-Process Registry & ISR |
                                       +------------------------------+
```

### Explicit Named Components
1. [`ReplicationManager`](file:///d:/Distributed%20Message%20Broker/src/main/java/com/broker/replication/ReplicationManager.java): Drives partition write replication, follower sync, and watermark advancement based on `AckMode`.
2. [`IsrTracker`](file:///d:/Distributed%20Message%20Broker/src/main/java/com/broker/replication/IsrTracker.java): Continuously monitors follower replica lag offsets and fetch latency; dynamically expels degraded replicas from the ISR set.
3. [`LeaderElector`](file:///d:/Distributed%20Message%20Broker/src/main/java/com/broker/election/LeaderElector.java): Conducts leader elections when a leader crashes; only promotes alive replicas within the current ISR that possess the highest log end offset (LEO).
4. [`ClusterController`](file:///d:/Distributed%20Message%20Broker/src/main/java/com/broker/election/ClusterController.java): Heartbeat monitor and partition failover coordinator.
5. [`TopologyReconciler`](file:///d:/Distributed%20Message%20Broker/src/main/java/com/broker/dsl/TopologyReconciler.java): Declarative reconciliation loop that applies YAML topology specifications to the in-memory `ClusterRegistry`.
6. [`ZoneAwarePlacementStrategy`](file:///d:/Distributed%20Message%20Broker/src/main/java/com/broker/dsl/ZoneAwarePlacementStrategy.java): Distributes partition replicas across multiple availability zones/datacenters to eliminate single failure domains.
7. [`IdempotentProducer`](file:///d:/Distributed%20Message%20Broker/src/main/java/com/broker/producer/IdempotentProducer.java) & [`ProducerSequenceTracker`](file:///d:/Distributed%20Message%20Broker/src/main/java/com/broker/producer/ProducerSequenceTracker.java): Broker-side sequence deduplication preventing duplicate records upon network retries.
8. [`ConsumerGroupCoordinator`](file:///d:/Distributed%20Message%20Broker/src/main/java/com/broker/consumer/ConsumerGroupCoordinator.java): Manages consumer membership, failure detection, and fair partition rebalancing.
9. [`FlowController`](file:///d:/Distributed%20Message%20Broker/src/main/java/com/broker/backpressure/FlowController.java): Protects broker memory from unbounded growth by applying dynamic backpressure when consumer lag exceeds threshold.
10. [`NetworkPartitionGuard`](file:///d:/Distributed%20Message%20Broker/src/main/java/com/broker/chaos/NetworkPartitionGuard.java): Eliminates split-brain by requiring strict majority quorum reachability for active leadership.
11. [`BrokerServer`](file:///d:/Distributed%20Message%20Broker/src/main/java/com/broker/net/BrokerServer.java): Physical TCP network listener running `java.net.ServerSocket` with thread pool connection dispatching.
12. [`BrokerClient`](file:///d:/Distributed%20Message%20Broker/src/main/java/com/broker/net/BrokerClient.java): Real `java.net.Socket` client managing length-prefixed binary framing for `PRODUCE`, `FETCH`, and `METADATA`.

---

## 🔌 Two-Tier Execution Model: In-Process Consensus & Real TCP Networking

To ensure both **fast, hermetic CI verification** and **production-realistic wire-level networking**, this project implements a two-tier architectural design:

```
+---------------------------------------------------------------------------------------------------+
|                     TIER 1: HERMETIC IN-PROCESS CONSENSUS ENGINE (Fast CI)                       |
|  - Deterministic state machine simulating ISR expansion/shrinkage, Max-LEO leader election,      |
|    and split-brain prevention without depending on non-deterministic external network jitter.     |
|  - Executes 30 in-memory unit/stress tests (0 Mockito mocks) inside one JVM heap.                  |
|  - Note: Consensus, replication, and ISR management run in-process within a single JVM.           |
|    Separate BrokerNodeMain OS processes do not form a multi-node cluster over TCP.               |
+---------------------------------------------------------------------------------------------------+
                                                  |
                                                  v
+---------------------------------------------------------------------------------------------------+
|                        TIER 2: REAL TCP SOCKET & BACKGROUND TIMER NETWORK                         |
|  - [BrokerServer]: Binds real OS TCP ServerSockets (java.net.ServerSocket) on 127.0.0.1.          |
|  - [BrokerClient]: Connects real TCP Sockets (java.net.Socket) with socket read timeouts.         |
|  - Length-Prefixed Wire Framing: [4-byte length header][UTF-8 JSON Payload].                      |
|  - Real Background Scheduled Heartbeats: ClusterController runs ScheduledExecutorService          |
|    at fixed clock intervals, measuring real wall-clock heartbeat failure timeouts.                |
|  - Tested: 2 real loopback socket tests in RealSocketNetworkingTest.java and                      |
|    50 deterministic crash cycles (in-memory) in TimedRealFailoverStressTest.java.                 |
+---------------------------------------------------------------------------------------------------+
```

### Where Does The Clock Run?
1. **Synchronous Election Test (`< 50 ms` assertion)**: `ChaosFailureTest.testKillLeaderBoundedDowntimeAndZeroLoss` invokes `simulateNodeFailure` synchronously and asserts `elapsedMs < 50` (actual ms value is not printed).
2. **Real Wall-Clock Detection & Failover (`450 ms <= elapsed < 1500 ms` assertion)**: Driven by the background `ScheduledExecutorService` in `ClusterController`:
   $$\text{Failover Latency} = \text{Heartbeat Timeout} + \text{Sweep Resolution} + \text{Election + Polling Overhead}$$
   In [`TimedRealFailoverStressTest.java`](src/test/java/com/broker/election/TimedRealFailoverStressTest.java), this runs with a `500 ms` heartbeat timeout and `50 ms` sweep interval; recorded single-run values are captured in `docs/evidence/03-wall-clock-failover.txt` and [`docs/failure-tests.md`](docs/failure-tests.md).

---

## 📊 Deep-Dive Design Diagrams (Mermaid.js)

### 3.1 Simulated Multi-Zone Replication & Quorum ACK Lifecycle

```mermaid
sequenceDiagram
    autonumber
    actor Producer as Idempotent Producer
    participant Leader as Broker 1 (Leader, Mumbai)
    participant Follower1 as Broker 2 (Follower, Bangalore)
    participant Follower2 as Broker 3 (Follower, Delhi)
    participant Isr as IsrTracker

    Producer->>Leader: send(key, payload, seq=42, ack=QUORUM_ISR)
    Leader->>Leader: CommitLog.append(msg) [LEO = 43]
    
    par Parallel Follower Fetch
        Leader->>Follower1: replicate(msg, offset=42)
        Follower1->>Follower1: CommitLog.append(msg)
        Follower1-->>Leader: ack(offset=42)
        Leader->>Isr: recordReplicaFetch(b-2, offset=43)
    and
        Leader->>Follower2: replicate(msg, offset=42)
        Follower2->>Follower2: CommitLog.append(msg)
        Follower2-->>Leader: ack(offset=42)
        Leader->>Isr: recordReplicaFetch(b-3, offset=43)
    end

    Note over Leader,Isr: Quorum check: Acks received (3) >= Quorum threshold (2)
    Leader->>Leader: HighWatermark.set(43)
    Leader-->>Producer: ACK (assignedOffset=42, status=COMMITTED)
```

### 3.2 Dynamic In-Sync Replica (ISR) State Machine

```mermaid
stateDiagram-v2
    [*] --> IN_SYNC: Replicas Initialized
    IN_SYNC --> EXPELLED_FROM_ISR: Offset Lag > maxLagOffsets (5) OR Silence > maxLagMs (2000ms)
    EXPELLED_FROM_ISR --> IN_SYNC: Caller updates offset via recordReplicaFetch and evaluateIsr
    EXPELLED_FROM_ISR --> PARTITION_UNDER_REPLICATED: ISR count < configured replication factor
    PARTITION_UNDER_REPLICATED --> UNDER_REPLICATED_GAUGE: broker_under_replicated_partitions = 1 (unit-tested only)
    PARTITION_UNDER_REPLICATED --> ALL_ISR_WRITE_FAIL: ack=ALL_ISR fails to prevent silent un-replicated write
    PARTITION_UNDER_REPLICATED --> IN_SYNC: Test/caller drives catch-up and re-evaluates ISR
```

### 3.3 Partition Failover & Zero-Loss Leader Election

```mermaid
flowchart TD
    A[Leader Node b-1 Marked DEAD] --> B[Heartbeat Monitor Detects Silence > timeout (default 1500ms; 500ms in test)]
    B --> C[ClusterController triggers LeaderElector]
    C --> D{Query IsrTracker: Filter alive ISR members}
    D -- Empty ISR --> E[Halt Partition / Go Offline to prevent data loss]
    D -- Candidates Found --> F[Inspect Broker Logs: Find candidate with Max LEO]
    F --> G[Candidate b-2 selected with highest replicated offset]
    G --> H[Increment Leader Epoch: Epoch = Epoch + 1]
    H --> I[Update Partition.leaderId = b-2]
    I --> J[MetadataService notifies Producers & Consumers]
    J --> K[New Leader Ready After Detection + Election (see docs/evidence/)]
```

### 3.4 Declarative Infrastructure DSL Reconciliation Loop

```mermaid
flowchart LR
    YAML[specs/topology-cluster.yaml] -->|Parse| Spec[ClusterTopologySpec]
    Spec --> Reconciler[TopologyReconciler]
    Cluster[Live ClusterRegistry] --> Reconciler
    Reconciler -->|Compute Diff| Diff{Drift Detected?}
    Diff -- No --> Converged[Status: CONVERGED]
    Diff -- Yes --> Engine[ZoneAwarePlacementStrategy]
    Engine --> Actions[1. Register Missing Brokers<br/>2. Create Topics & Partitions<br/>3. Spread Replicas >= minDistinctZones<br/>4. Flag Under-Replicated Partitions]
    Actions --> Cluster
```

---

## 🔄 Cross-Project Idempotency & Delivery Semantics

Across our three production systems, idempotency represents our **unified consistency philosophy**:

| Dimension | Movie Booking Platform (CineBook) | URL Shortener Platform | Distributed Message Broker |
| :--- | :--- | :--- | :--- |
| **Domain** | Concurrency Seat Holds & Payment Gateways | High-throughput Redirect Analytics | Partitioned Log Storage & Rebalance |
| **Idempotency Key** | `idempotency_key` header + HMAC webhook SHA | Monotonic distributed counter + IP hash | `producerId` + per-partition `sequenceNumber` |
| **Storage State** | Redis TTL Lock + DB Unique Constraint | Atomic Redis BitSet / HyperLogLog | Concurrent broker deduplication memory index |
| **Failure Defense** | Dual webhook replay suppression | Double-count click clickstream filter | Ack timeout producer retry suppression |
| **Guarantees** | Exactly-once ledger credit | Exactly-once counted analytic hit | Deduplicated in-memory partition append (single JVM) |

### Downstream Consumer Effectively-Exactly-Once Processing
Just as payment webhooks achieve exactly-once ledger mutation via HMAC signature verification and deduplication tables, consumer applications using [`IdempotentConsumer`](file:///d:/Distributed%20Message%20Broker/src/main/java/com/broker/consumer/IdempotentConsumer.java) pair broker at-least-once message delivery with a downstream idempotent business key:
1. Producer assigns unique message ID / UUID.
2. Broker delivers message reliably (at-least-once).
3. If an in-flight partition rebalance forces consumer rewind, the consumer intercepts duplicated deliveries, verifies local processed keys, and skips re-execution of side effects.

---

## 🛠️ Infrastructure DSL for Unified Topology Management

Targeting the Juspay Infrastructure COE JD requirement: *"Infrastructure DSL for unified management at scale"*.

Rather than executing imperative commands (`kafka-topics.sh --create ...`), operators manage the entire cluster through a declarative YAML topology definition:

```yaml
version: v1alpha1
brokers:
  - id: broker-mum-01
    host: 10.14.1.10
    port: 9092
    zone: ap-south-1a-mumbai
  - id: broker-blr-01
    host: 10.15.2.20
    port: 9092
    zone: ap-south-1b-bangalore
  - id: broker-del-01
    host: 10.16.3.30
    port: 9092
    zone: ap-south-1c-delhi-edge

topics:
  - name: juspay-payment-authorizations
    partitions: 3
    replicationFactor: 3
    placementPolicy:
      minDistinctZones: 3
```

### The Reconciliation Engine (Terraform & K8s Parallel)
[`TopologyReconciler`](file:///d:/Distributed%20Message%20Broker/src/main/java/com/broker/dsl/TopologyReconciler.java) implements a continuous reconciliation control loop:
- **Desired State** $\ne$ **Actual State**: Reconciler computes delta, assigns missing partitions, provisions brokers, and reconciles differences automatically.
- **Declarative Idempotency**: Running the reconciler $N$ times produces zero side effects if the cluster is already in the declared state.
- **Zone Spread Invariant**: Enforces `minDistinctZones`, verifying that no topic partition has all replicas in the same physical or simulated failure domain.

---

## ⚡ Backpressure & Flow Control

When producer ingress rate persistently outpaces downstream consumers, unbounded message accumulation exhausts broker heap memory.
[`FlowController`](file:///d:/Distributed%20Message%20Broker/src/main/java/com/broker/backpressure/FlowController.java) continuously tracks consumer lag:
$$\text{Lag} = \text{HighWatermark} - \text{CommittedOffset}_{\text{consumerGroup}}$$

Policies supported:
1. **`REJECT_WITH_BUSY`**: Throws [`BrokerBusyException`](file:///d:/Distributed%20Message%20Broker/src/main/java/com/broker/backpressure/BrokerBusyException.java), instructing the upstream producer to back off and retry.
2. **`THROTTLE_PRODUCER`**: Injects proportional sleep latency directly at the ingress gateway to match consumer throughput capacity.

---

## 📈 Observability & Prometheus / Grafana Dashboard

Observability instrumentation is built on Micrometer and Prometheus:

> **Honest Operational Status**: The metrics below are instrumented and thoroughly verified in
> unit tests (`ObservabilityMetricsTest`), but `BrokerMetrics` is **not** currently wired into the
> running `BrokerNodeMain` or exposed over an HTTP `/metrics` scrape endpoint.

### Core Exported Prometheus Metrics
- `broker_messages_in_total` (Counter): Cumulative message ingress volume.
- `broker_under_replicated_partitions` (Gauge): Partitions whose active ISR is below configured replication factor (primary alert trigger).
- `broker_active_nodes_count` (Gauge): Total healthy alive brokers.
- `broker_leader_elections_total` (Counter): Total leader failover events.
- `broker_producer_duplicates_suppressed_total` (Counter): Idempotent duplicates rejected.
- `broker_backpressure_events_total` (Counter): Rate throttling events.
- `broker_replication_latency_ms` (Timer): Histogram of replication quorum roundtrip latency.

### Grafana Dashboard Template
An unattached template JSON is provided at [`dashboards/grafana-broker-overview.json`](dashboards/grafana-broker-overview.json) (no running Prometheus server, `prometheus.yml`, or alert rules file exists in this repository). It defines 8 panels covering:
- Illustrative availability formula panel (template only — not a live SLA)
- Message ingress rate (`rate(broker_messages_in_total[1m])`)
- Under-replicated partitions gauge
- Replication latency percentiles (`p95 / p99`)
- Active nodes, leader elections, duplicates suppressed, and backpressure events

---

## 💥 Chaos Testing, Real Wall-Clock Timers & Split-Brain Invariant Proofs

Logged in detail in [`INCIDENTS.md`](INCIDENTS.md) (all scenarios are **in-process simulations**):

1. **Follower Crash Test**:
   - Simulated follower marked `DEAD` mid-stream (`ChaosFailureTest`).
   - ISR shrinks; `isUnderReplicated` returns `true` (`broker_under_replicated_partitions` gauge is verified separately in `ObservabilityMetricsTest`).
   - Subsequent writes continue via remaining ISR quorum.
2. **Real Wall-Clock Background Failover**:
   - Simulated leader stops heartbeating with background `ScheduledExecutorService` active (`500 ms` timeout, `50 ms` sweep interval).
   - Asserts `450 ms <= elapsedMs < 1500 ms`. Recorded single-run measurements are saved in `docs/evidence/03-wall-clock-failover.txt` and [`docs/failure-tests.md`](docs/failure-tests.md).
3. **Split-Brain Network Partition Test**:
   - 5 in-memory nodes partitioned via string ID sets (`ChaosInjector`) into `{b-1, b-2, b-3}` (majority 3) and `{b-4, b-5}` (minority 2).
   - Minority leader detects loss of quorum (`2 < 3`) and sets `leaderId = null` via [`NetworkPartitionGuard`](src/main/java/com/broker/chaos/NetworkPartitionGuard.java).
4. **50 Consecutive Simulated Failure Cycles**:
   - Deterministic 50-iteration loop in [`TimedRealFailoverStressTest.java`](src/test/java/com/broker/election/TimedRealFailoverStressTest.java) alternating leader/follower crashes in memory.
   - Final assertion reads the current leader's in-memory `CommitLog` and confirms **50/50** acknowledged messages match expected payloads and offsets `0..49`.
   - **Important**: Node recovery and replica log catch-up are performed manually by the **test code**, not by broker code.

---

## ⚖️ CAP Theorem Tradeoff Analysis: Broker vs. Payment Engine

A core systems-engineering signal is justifying why different architectural components make deliberate, contrasting CAP-theorem tradeoffs:

```
                  CONSISTENCY (C)
                     /\
                    /  \
                   /    \
   CineBook / Juspay     \
   Payment Engine         \
   (CP Architecture)       \
         /                  \
        /                    \
       /                      \
      /________________________\
AVAILABILITY (A)             PARTITION TOLERANCE (P)
                               \
                                \
                     Distributed Message Broker
                     (AP with Tunable Consistency)
```

1. **Payment Engine (CP - Consistency over Availability)**:
   - In financial ledgers, double-spending or stale account balances are catastrophic.
   - If a network partition occurs, the payment gateway **fails closed** (rejects payments) rather than risking ledger discrepancies.
2. **Distributed Message Broker (AP with Tunable Consistency)**:
   - In distributed event ingestion, high availability and low latency are prioritized.
   - Via `AckMode`, producers tune the tradeoff per topic:
     - `LEADER_ONLY` (AP mode): Ultra-low latency for telemetry.
     - `QUORUM_ISR` (Balanced): Majority durability surviving single-node failure.
     - `ALL_ISR` (CP mode): Full ISR replication for financial audit logs.

---

## 💼 Defensible Interview & Resume Bullets (Simulated In-Process Model)

These bullets reflect the exact, verified reality of this repository and can be defended with total confidence in any deep technical interview:

- **Simulated Multi-Zone Replica Placement**: Designed and implemented a Kafka-style partitioned message broker in Java 21 featuring in-memory commit logs, dynamic In-Sync Replica (ISR) tracking, and simulated multi-zone fault domain placement to model availability zone diversity without cross-datacenter infrastructure.
- **Simulated Failover & Zero Acknowledged Data Loss**: Built an automated leader election engine promoting highest-replicated-offset (Max-LEO) ISR candidates; sustained **zero acknowledged message loss in the final leader's in-memory log** across **50 deterministic simulated crash-recovery cycles** (replica recovery/catch-up driven by test code, not broker code).
- **Real Background Clock Failure Detection**: Engineered failure detection with `ScheduledExecutorService` driving background heartbeat sweeps; verified wall-clock failover within `450–1500 ms` assertion bounds using a `500 ms` heartbeat timeout and `50 ms` sweep interval (see `docs/evidence/` for recorded single-run output).
- **TCP Socket Wire Protocol**: Implemented client-server networking using `java.net.ServerSocket` and `java.net.Socket` with length-prefixed framing for remote `PRODUCE`, `FETCH`, duplicate suppression, and cluster metadata discovery against a local broker instance.
- **Declarative Infrastructure DSL**: Created a YAML-based topology specification and reconciler (Terraform/Kubernetes pattern) that automatically provisions topics, enforces simulated multi-zone replica spread, and flags under-replicated partitions in memory.
- **Split-Brain Elimination Under Simulated Partitions**: Implemented majority-quorum fencing in an asymmetric network partition simulator, proving that isolated minority leaders step down immediately to prevent dual active leaders in the simulated cluster.

---

## 🔍 Simplifications Relative to Apache Kafka & Raft

To maintain academic and professional integrity, we explicitly document where this architecture simplifies real-world distributed implementations:

1. **Leader Election Coordination**:
   - *Kafka / Raft*: KRaft utilizes an event-driven Raft quorum state machine with candidate terms and vote requests across distributed nodes; ZooKeeper uses ephemeral sequential z-nodes.
   - *This Implementation*: `LeaderElector` and `ClusterController` implement an atomic coordinator evaluating the same ISR membership and highest LEO selection rules, with `ClusterController` executing periodic background heartbeat sweeps via `ScheduledExecutorService`.
2. **Network Protocol**:
   - *Kafka*: Custom binary TCP wire protocol with zero-copy page cache transfers (`sendfile`).
   - *This Implementation*: Length-prefixed framing over `java.net.ServerSocket` and `java.net.Socket` handling `PRODUCE`, `FETCH`, `HEARTBEAT`, and `METADATA`.
3. **Storage Tiering**:
   - *Kafka*: Segmented `.log` and `.index` files on persistent NVMe/SSD storage.
   - *This Implementation*: In-memory indexed commit logs with offset binary searching and segment truncation.
4. **Multi-Node Inter-Process Replication**:
   - *Kafka*: Replicas communicate over cross-host TCP connections.
   - *This Implementation*: Replication and ISR tracking execute in-memory within a single JVM process; separate `BrokerNodeMain` OS processes each maintain an isolated in-memory registry and do not replicate to each other over TCP.
5. **Observability Endpoint**:
   - *Kafka*: JMX / Prometheus HTTP exporter exposed on a dedicated network port.
   - *This Implementation*: `BrokerMetrics` verified in unit tests; exposing an HTTP `/metrics` endpoint is a future production roadmap item.

---

## 🧪 Build & Automated Test Suite Execution

### Prerequisites
- Java 21 or Java 25 LTS
- Apache Maven 3.9+

### Running All Test Suites
```bash
mvn clean test
```

### Complete Test Coverage Overview (32 Zero-Mock Tests: 2 Real Loopback TCP Socket, 30 In-Memory)
- [`CoreBrokerTest.java`](file:///d:/Distributed%20Message%20Broker/src/test/java/com/broker/core/CoreBrokerTest.java): CommitLog monotonic offsets, key hash partitioning, consumer offset commits.
- [`ReplicationTest.java`](file:///d:/Distributed%20Message%20Broker/src/test/java/com/broker/replication/ReplicationTest.java): Quorum replication, `AckMode` validation, ISR lag expulsion and re-entry.
- [`LeaderElectionTest.java`](file:///d:/Distributed%20Message%20Broker/src/test/java/com/broker/election/LeaderElectionTest.java): Highest-LEO leader election, bounded failover window, zero acknowledged data loss in the simulated cluster.
- [`TimedRealFailoverStressTest.java`](src/test/java/com/broker/election/TimedRealFailoverStressTest.java): Background wall-clock heartbeat failure timing (`500 ms` timeout, `50 ms` sweep) via `ScheduledExecutorService`, plus 50 deterministic in-memory crash-recovery cycles (catch-up driven by test code).
- [`IdempotentProducerConsumerTest.java`](file:///d:/Distributed%20Message%20Broker/src/test/java/com/broker/producer/IdempotentProducerConsumerTest.java): Sequence deduplication, gap detection, consumer replay idempotency.
- [`ConsumerGroupRebalanceTest.java`](file:///d:/Distributed%20Message%20Broker/src/test/java/com/broker/consumer/ConsumerGroupRebalanceTest.java): Disjoint partition assignment, mid-stream consumer death rebalancing.
- [`BackpressureTest.java`](file:///d:/Distributed%20Message%20Broker/src/test/java/com/broker/backpressure/BackpressureTest.java): Consumer lag calculation, `BrokerBusyException` rejection, producer throttling.
- [`TopologyDslReconcilerTest.java`](file:///d:/Distributed%20Message%20Broker/src/test/java/com/broker/dsl/TopologyDslReconcilerTest.java): Declarative YAML parsing, idempotent reconciliation, dynamic partition expansion.
- [`ObservabilityMetricsTest.java`](file:///d:/Distributed%20Message%20Broker/src/test/java/com/broker/metrics/ObservabilityMetricsTest.java): Micrometer Prometheus instrumentation and OpenMetrics format validation.
- [`MultiDcPlacementTest.java`](file:///d:/Distributed%20Message%20Broker/src/test/java/com/broker/topology/MultiDcPlacementTest.java): Multi-AZ fault domain auditing, whole datacenter outage survivability.
- [`ChaosFailureTest.java`](file:///d:/Distributed%20Message%20Broker/src/test/java/com/broker/chaos/ChaosFailureTest.java): Network partition injection, minority leader step-down, split-brain immunity.
- [`RealSocketNetworkingTest.java`](file:///d:/Distributed%20Message%20Broker/src/test/java/com/broker/net/RealSocketNetworkingTest.java): Real `ServerSocket` and `Socket` wire protocol tests for produce, fetch, metadata query, and duplicate suppression.

---

## 🐳 Run in Docker (Single-Node Container)

The broker is containerized via a multi-stage `Dockerfile` (`maven:3.9.9-eclipse-temurin-21` -> `eclipse-temurin:21-jre`) running as a non-root user (`broker`, UID 10001) with a real TCP socket healthcheck.

Because `BrokerNodeMain` binds strictly to the loopback interface `127.0.0.1` inside the container, client interactions are executed directly inside the container namespace:

```bash
# 1. Build and start the broker container in the background
docker compose up -d

# 2. Verify health status (waits for TCP 127.0.0.1:9092)
docker compose ps

# 3. Query cluster partition metadata
docker compose exec broker java -cp "/app/app.jar:/app/lib/*" com.broker.BrokerClientMain 127.0.0.1 9092 metadata payments 0

# 4. Produce a message over the real TCP socket
docker compose exec broker java -cp "/app/app.jar:/app/lib/*" com.broker.BrokerClientMain 127.0.0.1 9092 produce payments 0 producer-01 "DEMO_PAYLOAD_TX_1001"

# 5. Fetch the committed message back from the partition log
docker compose exec broker java -cp "/app/app.jar:/app/lib/*" com.broker.BrokerClientMain 127.0.0.1 9092 fetch payments 0 0

# 6. Stop and remove the container
docker compose down
```

---

## 🔬 Run the Failure Tests

Detailed test commands, assertions, and invariant breakdowns are documented in [`docs/failure-tests.md`](docs/failure-tests.md).
To run the complete automated test suite and all three headline resilience tests while capturing raw console evidence to `docs/evidence/`, run:

```bash
bash scripts/collect-evidence.sh
```
