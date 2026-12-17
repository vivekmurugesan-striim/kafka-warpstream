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
9. [Configuring a Striim app to write to WarpStream](#9-configuring-a-striim-app-to-write-to-warpstream)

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

## 9. Configuring a Striim app to write to WarpStream

What we learned from tuning a Striim 5.4.2 app (Oracle `DatabaseReader` → `KafkaWriter` +
`AvroFormatter`) against the WarpStream playground, compared with the same app writing to
a local Confluent broker. Everything here was measured on the test VM unless marked
otherwise.

### What matters most

Because each KafkaWriter is limited by acknowledgement time (section 5), **the only
setting that raised throughput substantially was the number of KafkaWriter targets**
writing in parallel. Kafka producer settings, partition count and `ParallelThreads`
barely moved it.

| Change tried on WarpStream | Records/s before → after | Effect |
|---|---|---|
| Producer tuning in `KafkaConfig` (`linger.ms`, `batch.size`, `buffer.memory`, `compression.type`) | ~1,000 → ~730–1,000 | None |
| `linger.ms` 100 → 1000 | 728 → 729 | None: produce requests stayed at ~10/s |
| Topic partitions 12 → 48 | ~1,080 → ~960 | None |
| `ParallelThreads` not set → 4 | ~730 → ~1,080 | Small; still one Kafka producer |
| Stream split by key across **4** KafkaWriter targets | ~1,080 → **~4,190** (peak ~4,560) | **~4×** |
| Stream split by key across **8** KafkaWriter targets | ~4,190 → ~3,080 | Worse: limits shared inside Striim, and VM memory nearly exhausted |

With Confluent, a single writer with Striim's default settings reached **~40,000
records/s on a 1-partition topic**, so none of this tuning is needed there.

### Parameters: standard Kafka vs WarpStream

| Parameter | Where | Standard Kafka (Confluent run) | WarpStream | Why |
|---|---|---|---|---|
| Number of KafkaWriter targets | TQL: one `CREATE TARGET` per writer, fed by a routing CQ | 1 | **2–4**, split by key (see below); more only with spare memory and CPU | Each writer keeps ~4 batches in flight; more writers means more in flight. Measured ~1k → ~4.2k records/s with 4 |
| Split streams | `CREATE STREAM … OF Global.WAEvent;` before each routing CQ | not needed | **Required** with `AvroFormatter formatAs: 'Native'` | Without it the CQ creates a new event type and the formatter fails to compile ("Native modes are only supported with WAEvent") |
| Routing condition | CQ `WHERE` | not needed | `TO_LONG(s.data[0]) % N = i` on the primary key | Same key always goes to the same writer, and `PartitionKey: UseMessageKey` keeps it on the same partition, so per-key order is kept |
| `ParallelThreads` | KafkaWriter | not set | 1–4 (small gain) | Adds processing threads, not producers |
| `CheckpointTopicConfig` `PartitionCount` | KafkaWriter | 1 | **≥ `ParallelThreads`** | Striim warns that fewer checkpoint partitions than threads can cause recovery failures and data loss |
| `KafkaConfig`: `linger.ms`, `batch.size` | KafkaWriter | Kafka defaults | No measurable effect; Striim batches itself. `batch.size=65536` is a candidate if writers wait on memory (not yet tested) | Striim's own per-partition batcher reads these, but the request pattern didn't change |
| `KafkaConfig`: `buffer.memory` | KafkaWriter | Kafka default (32 MB) | **~64 MB per writer** | Keeps memory bounded when running several writers |
| `KafkaConfig`: `compression.type` | KafkaWriter | none | `lz4` (harmless) | Fewer bytes to store; no throughput effect measured |
| `CommitPolicy` | KafkaWriter | `EventCount=10000;Interval=15s` | `EventCount=500000;Interval=30s` | Each commit waits for in-flight data, about one ~490 ms round trip on WarpStream. Not measured in isolation |
| `E1P` | KafkaWriter | `false` | `false` | Exactly-once mode (`true`) wasn't tested; it adds transactional round trips, which cost more on WarpStream |
| `AutoCreateTopic` | KafkaWriter | `true` (created 1 partition) | **`false`**, pre-create the topic | A playground reset or expiry empties the cluster; auto-create then silently made a 1-partition topic |
| Topic partitions | `kafka-topics --create` | 1 was enough | 12 (no gain from 48) | The limit is per writer, not per partition |
| `PartitionKey` / `MessageKey` | KafkaWriter | `UseMessageKey` / `PrimaryKey` | Same | Keeps per-key ordering, also across split writers |
| Schema Registry | `AvroFormatter` | Local Confluent Schema Registry (~1 ms) | Agent's built-in registry; producer-side lookups ~370–420 ms | Striim looks a schema up once and caches it: no registry calls seen during steady writes, so not a bottleneck |
| Source (`DatabaseReader`) | Source | `FetchSize 10000` | Same | Not the limit: it reached ~40k records/s on Confluent and bursts of 11k+ on WarpStream before the writer held it back |
| Striim JVM heap (`-Xmx`) | Striim startup config | 12 GB | **~8 GB** on a 15.5 GB VM shared with Oracle and the agent | The playground agent keeps all data in RAM; with 8 writers the VM was left with ~1 GB free and no swap |

### WarpStream-side settings

| Setting | Playground (this stack) | BYOC / `agent` mode | Effect on Striim |
|---|---|---|---|
| Control plane region | GCP `us-east1`, fixed | Choose a region near the VM | Shorter commit round trip on every write |
| `-batchTimeout` | Not accepted (250 ms) | Lower, e.g. 50–100 ms (more storage writes, more cost) | Shorter time to acknowledge |
| `-bucketURL` | `mem://` (agent RAM) | `s3://…` in the same region, or `file:///…` with a volume | Durable storage; agent memory no longer grows with data |
| Rate limits, 12-hour expiry | Yes | No | Required for long or repeatable runs |

Each writer's throughput scales with 1 ÷ acknowledgement time, so halving WarpStream's
latency roughly doubles what every writer can do.

### Split-by-key pattern (tested on Striim 5.4.2)

```mermaid
flowchart LR
    SRC["DatabaseReader<br/>(Oracle TRANS)"] --> OS["OutputStream<br/>(WAEvent)"]
    OS --> CQ0["CQ: ID % 4 = 0"] --> S0["Split0_Stream<br/>OF Global.WAEvent"] --> T0["KafkaWriter Target_0"]
    OS --> CQ1["CQ: ID % 4 = 1"] --> S1["Split1_Stream"] --> T1["KafkaWriter Target_1"]
    OS --> CQ2["CQ: ID % 4 = 2"] --> S2["Split2_Stream"] --> T2["KafkaWriter Target_2"]
    OS --> CQ3["CQ: ID % 4 = 3"] --> S3["Split3_Stream"] --> T3["KafkaWriter Target_3"]
    T0 & T1 & T2 & T3 --> TOPIC[("One topic, 12 partitions")]
```

One branch of the TQL. Repeat it for each `i` from 0 to N-1, giving every target the same
properties and the same topic. Connection profile names are from the test setup; the
full tested apps also set `CheckpointTopicConfig`, `SchemaEvolution` and `PersistSchema`.

```sql
CREATE STREAM App_Split0_Stream OF Global.WAEvent;

CREATE CQ App_Split0_CQ
INSERT INTO App_Split0_Stream
SELECT * FROM App_OutputStream s
WHERE TO_LONG(s.data[0]) % 4 = 0;

CREATE TARGET App_Target_0 USING Global.KafkaWriter (
  ConnectionProfileName: 'admin.Kafka_WarpStr_Connection_Profile',
  Topics: 'TransPerfTest',
  ParallelThreads: 4,
  AutoCreateTopic: false,
  E1P: false,
  KafkaConfig: 'linger.ms=100;batch.size=1048576;buffer.memory=67108864;max.request.size=16777216;compression.type=lz4',
  KafkaConfigPropertySeparator: ';',
  KafkaConfigValueSeparator: '=',
  CommitPolicy: 'EventCount=500000;Interval=30s',
  MessageKey: 'PrimaryKey',
  PartitionKey: 'UseMessageKey' )
FORMAT USING Global.AvroFormatter (
  formatAs: 'Native',
  useSchemaRegistryConnectionProfile: 'true',
  SchemaRegistryConnectionProfileName: 'admin.SchemaRegistry_CP',
  SchemaRegistrySubjectName: 'UseTopicName' )
INPUT FROM App_Split0_Stream;
```

`data[0]` is the first column of the source table, here the numeric primary key `ID`. For
a text key, route on a hash of the key instead.

Things to know about this pattern:

* Every routing CQ reads the whole stream, so CPU grows with the number of writers.
* Check afterwards that the topic's record count matches the source row count. The writer
  is at-least-once, so retries can produce duplicates.
* Beyond 4 writers on the test VM, throughput fell: the writers were all saturated, but
  each produced fewer requests per second. Something shared inside Striim limits them,
  as did VM memory. Retest on a larger VM before going further.

### How to tell what limits a run

| Check | Command | What it tells you |
|---|---|---|
| Produce requests and latency | `bash scripts/ws-sample.sh 60` | Records/s ÷ requests/s = records per request; requests/s × latency = requests in flight (~4 per writer) |
| Schema Registry calls | same, `SR` rows | Rows at several calls/s mean the registry is in the way; none were seen in our runs |
| Writer saturated? | `jcmd <pid> Thread.print \| grep -c onEmitFailure` | ≥ 1 per writer: writers are refusing input, so the writer side is the limit |
| Producers per writer | `jcmd <pid> Thread.print \| grep -c '^"kafka-producer-network-thread'` | One per KafkaWriter target, regardless of `ParallelThreads` |
| Memory | `free -m`, `jcmd <pid> GC.heap_info` | Free memory on the VM and heap actually in use; the playground agent's memory grows with data |
| Broker baseline | `scripts/perf-test.sh` against each broker | What a plain producer achieves; compare Striim's rate with scenario A (untuned) and B (tuned) |

### Open question for Striim

Striim's KafkaWriter module contains `batchSendThreads`, `BatchSinkQueueSize`,
`EventSinkQueueSize` and `AsyncModeBatchPolicy`. If one of these, or another supported
property, raises the number or size of batches in flight per writer, a single writer could
get much closer to the tuned-producer gap (~4.4×) without splitting the stream. These
aren't documented, so confirm with Striim before using them.
