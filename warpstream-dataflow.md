# How data flows: WarpStream playground vs standard Kafka

This page explains where a record goes when a producer writes it, and why that makes the
**time to acknowledge a write** so different between WarpStream (as run by this stack) and
a standard Kafka broker. That difference explains the Striim KafkaWriter results in
[section 9 of the README](README.md#9-performance-testing-and-tuning).

Diagrams use [Mermaid](https://mermaid.js.org/) and render on GitHub.

## Contents

1. [Standard Kafka write path](#1-standard-kafka-write-path)
2. [WarpStream playground write path (this stack)](#2-warpstream-playground-write-path-this-stack)
3. [One produce request, side by side](#3-one-produce-request-side-by-side)
4. [Read path](#4-read-path)
5. [Why Striim's KafkaWriter feels the difference most](#5-why-striims-kafkawriter-feels-the-difference-most)
6. [Comparison table](#6-comparison-table)
7. [Measured on the test VM](#7-measured-on-the-test-vm)
8. [What changes outside the playground](#8-what-changes-outside-the-playground)

---

## 1. Standard Kafka write path

A Kafka broker stores data itself. Each partition has one **leader** broker that appends
records to its local log, and **follower** brokers that copy them.

```mermaid
flowchart LR
    P["Producer"] -->|"Produce request<br/>(batch for partition P0)"| L

    subgraph CL["Kafka cluster"]
        L["Leader broker for P0"] -->|"append"| LOG[("Local log segment<br/>(OS page cache, flushed to disk later)")]
        L -.->|"followers fetch new records<br/>(only when replication factor > 1)"| F1["Follower broker"]
        L -.-> F2["Follower broker"]
        F1 --> LOG1[("Local log copy")]
        F2 --> LOG2[("Local log copy")]
    end

    L ==>|"ack once in-sync replicas have it<br/>(acks=all)"| P
    KR["Cluster metadata<br/>(KRaft controllers, same cluster)"] -.->|"who leads which partition"| L
```

* The leader acknowledges once the record is in its log and, with `acks=all`, in every
  **in-sync replica**. Kafka doesn't wait for an `fsync` to disk; durability comes from
  replication.
* Offsets are assigned by the leader on the spot. Metadata (which broker leads which
  partition) lives inside the cluster.
* **The Confluent run on the test VM** used a single local broker with
  `min.insync.replicas=1`, so there was no replication wait: an acknowledgement took a
  few milliseconds.

## 2. WarpStream playground write path (this stack)

A WarpStream **agent** stores nothing itself and has no partition leaders. It collects
records from all clients into a batch, writes the batch to **object storage**, then
commits the batch to WarpStream's **control plane**, which assigns the offsets. Only then
does it acknowledge.

In playground mode the "object storage" is **in the agent's own memory**
(`-bucketURL` defaults to `mem://warpstream_playground`), and the control plane is
WarpStream's **playground control plane in GCP `us-east1`**.

```mermaid
flowchart LR
    P["Producer<br/>(Striim KafkaWriter)"] -->|"Produce request"| A

    subgraph VM["Test VM, AWS eu-north-1"]
        subgraph C["warpstream container (playground agent)"]
            A["Agent<br/>(stateless, no partition leaders)"] --> BUF["Batcher<br/>collects records from all clients<br/>flushes every batchTimeout (default 250 ms)"]
            BUF -->|"write one batch file"| OS[("Object storage<br/>playground: mem://warpstream_playground<br/>(in agent RAM)")]
        end
    end

    subgraph CP["WarpStream playground control plane, GCP us-east1"]
        META[("Metadata: topics, offsets,<br/>batch index, consumer groups,<br/>schemas")]
    end

    BUF ==>|"commit batch metadata over HTTPS<br/>(cross-Atlantic round trip)"| META
    META ==>|"offsets assigned"| A
    A ==>|"ack only after storage write<br/>AND control-plane commit"| P
```

* **No replication step:** durability comes from object storage (in production, S3 or
  similar). In playground mode the data is in RAM, so it is lost when the container
  restarts, and the agent's memory grows with every record written.
* **Two waits before every acknowledgement:** the batch timer, and a round trip to the
  control plane. On the test VM the whole produce request took **~490 ms** on average
  (agent metric `warpstream_agent_kafka_request_latency`, `Produce`).
* The batch timeout can be lowered with `-batchTimeout` in `agent` mode, but **playground
  mode does not accept it** (tested: no change in latency).

## 3. One produce request, side by side

Same request, two brokers. Times are approximate; only the WarpStream total (~490 ms) and
the Confluent behaviour (a few ms) were measured. The split of WarpStream's time between
its stages was not measured.

```mermaid
sequenceDiagram
    autonumber
    participant P as Producer
    participant K as Kafka leader broker
    participant D as Local log (page cache)

    Note over P,D: Standard Kafka, single local broker (as in the Confluent run)
    P->>K: Produce (batch)
    K->>D: Append records, assign offsets
    D-->>K: Appended
    K-->>P: Ack (a few ms)
```

```mermaid
sequenceDiagram
    autonumber
    participant P as Producer
    participant A as WarpStream agent
    participant B as Agent batcher
    participant S as Object storage (playground: agent RAM)
    participant M as Control plane (GCP us-east1)

    Note over P,M: WarpStream playground (this stack)
    P->>A: Produce (batch)
    A->>B: Add records to the open batch
    Note over B: Wait for batchTimeout<br/>(up to 250 ms by default)
    B->>S: Write batch file
    S-->>B: Stored
    B->>M: Commit batch metadata (HTTPS, eu-north-1 to us-east1)
    M-->>B: Offsets assigned
    B-->>A: Committed
    A-->>P: Ack (~490 ms measured on the test VM)
```

## 4. Read path

Reads don't affect the producer results, but complete the picture.

```mermaid
flowchart LR
    subgraph K["Standard Kafka"]
        C1["Consumer"] -->|"Fetch from offset"| LB["Leader broker"]
        LB -->|"read local log<br/>(usually page cache)"| LL[("Local log")]
    end

    subgraph W["WarpStream playground"]
        C2["Consumer"] -->|"Fetch from offset"| AG["Any agent"]
        AG -->|"which batch files hold<br/>these offsets?"| CPM[("Control plane<br/>us-east1")]
        AG -->|"read batch files<br/>(cached in the agent)"| OBJ[("Object storage<br/>playground: agent RAM")]
    end
```

## 5. Why Striim's KafkaWriter feels the difference most

A Kafka producer can hide a slow acknowledgement by sending **bigger batches** and keeping
**more requests in flight**. Striim's KafkaWriter does its own batching and, on the test
VM, kept about **4 small batches (~100 records each) in flight per writer**, whatever the
producer settings (`linger.ms`, `batch.size`, `buffer.memory`, partitions and
`ParallelThreads` didn't change it). So each writer's throughput is roughly:

> **records per second ≈ batches in flight × records per batch ÷ time to acknowledge**

```mermaid
sequenceDiagram
    participant W as Striim KafkaWriter (one writer)
    participant B as Broker

    Note over W,B: About 4 batches in flight, and a new batch goes out only when one is acknowledged
    par Batch 1
        W->>B: Batch 1 (~100 records)
    and Batch 2
        W->>B: Batch 2 (~100 records)
    and Batch 3
        W->>B: Batch 3 (~100 records)
    and Batch 4
        W->>B: Batch 4 (~100 records)
    end
    Note over W: Input buffer full: new records are refused<br/>and the source is held back
    B-->>W: Ack 1
    W->>B: Batch 5
    B-->>W: Ack 2
    W->>B: Batch 6
    Note over W,B: Confluent: each ack in a few ms → ~40,000 records/s<br/>WarpStream playground: each ack ~490 ms → ~1,000 records/s
```

| | Time to acknowledge | Per writer, measured |
|---|---|---|
| Confluent, single local broker | a few ms | ~40,000 records/s |
| WarpStream playground | ~490 ms | ~1,000 records/s |

Splitting the stream by key across several KafkaWriter targets multiplies this (about
4,000 records/s with 4 writers on the test VM), until resources shared inside Striim and
on the VM run out.

## 6. Comparison table

| | Standard Kafka (Confluent run) | WarpStream playground (this stack) |
|---|---|---|
| Who stores the data | Brokers, on local disk | Object storage. Playground: **in the agent's RAM** (`mem://`) |
| Partition leaders | One leader broker per partition | None: any agent can write to or read from any partition |
| Replication | Brokers copy data to followers (none here: single broker) | None: object storage provides durability (playground: none, RAM only) |
| Who assigns offsets | The partition leader, immediately | The control plane, when the batch is committed |
| Metadata | Inside the cluster (KRaft) | WarpStream control plane. Playground: **GCP `us-east1`**, remote from the VM |
| Acknowledged after | Leader append (+ in-sync replicas with `acks=all`) | Batch timer + storage write + control-plane commit |
| Produce latency on the test VM | a few ms | **~490 ms** |
| Survives a restart | Yes (on disk) | **No** in playground (RAM); cluster also expires after 12 hours |
| Memory use grows with data written | No (page cache is reclaimable) | **Yes** in playground (agent grew 1.2 → 2.5 GB during a run) |
| Scaling | Add brokers, rebalance partitions | Add stateless agents; nothing to rebalance |

## 7. Measured on the test VM

AWS eu-north-1, Oracle, Striim 5.4.2, Confluent and the WarpStream playground agent all
on one VM. Full details in the performance tracker workbook.

| Producer | Confluent | WarpStream playground | Confluent ÷ WarpStream |
|---|---|---|---|
| Plain Kafka producer, default settings, 1 partition | 23,094 records/s | 514 records/s | ~45× |
| Plain Kafka producer, tuned batching, 1 partition | 117,027 records/s | 26,759 records/s | ~4.4× |
| Striim KafkaWriter, one writer | ~40,230 records/s | ~1,080 records/s | ~37× |
| Striim KafkaWriter, 4 writers (WarpStream) vs 1 (Confluent) | ~40,230 records/s | ~4,190 records/s | ~9.6× |

A plain producer recovers most of WarpStream's latency penalty through tuning (~45× →
~4.4×). Striim's writer can't, because its own batching ignores those settings, so it
sees nearly the full untuned gap.

## 8. What changes outside the playground

A BYOC (bring your own cloud) WarpStream cluster changes two things that matter here:

```mermaid
flowchart LR
    P["Producer"] --> A["WarpStream agents<br/>(your VMs, same region)"]
    A -->|"write batch files"| S3[("S3 bucket in the same region<br/>(S3 Express One Zone for lower latency)")]
    A ==>|"commit metadata"| CP[("WarpStream control plane<br/>in a region near the agents")]
    CP ==> A
    A ==>|"ack"| P
```

* **Control plane near the agents:** the commit round trip shrinks from a
  transatlantic hop to an in-region one.
* **Lower `-batchTimeout`:** settable in `agent` mode (default 250 ms). Lower values cut
  latency but mean more object-storage writes, which cost money.
* **Real object storage:** S3 adds its own write latency compared with the playground's
  RAM, but data is durable and the agent's memory no longer grows with data written.
  To keep data on local disk instead, use `-bucketURL file:///<path>` with a volume.

Expect produce latency of a few hundred milliseconds or less, depending on these
settings. That still won't match a local single broker, so for Striim the other levers
remain: several writers, and a supported way to keep more batches in flight per writer.
