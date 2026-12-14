# WarpStream (Kafka-compatible) local test stack

A Docker Compose environment for testing writes to Kafka topics on **WarpStream**, with a
web UI (like Confluent Control Center) where you can view topic configuration and inspect
messages.

| Service            | What it is                                                         | URL / address                          |
|--------------------|--------------------------------------------------------------------|----------------------------------------|
| `warpstream`       | WarpStream Agent in **playground** mode (the Kafka "broker")       | `warpstream:9092` (in Docker), `localhost:9092` (host) |
| `kafka-ui`         | [Kafbat UI](https://github.com/kafbat/kafka-ui): topics, configs, partitions, consumer groups, message browser, produce from the browser | http://localhost:8081 |
| `redpanda-console` | [Redpanda Console](https://github.com/redpanda-data/console): a second UI with a strong message inspector (filters, JSON/Avro/Protobuf decoding) | http://localhost:8082 |
| `kafka-cli`        | Apache Kafka 3.9 CLI tools (`kafka-topics.sh`, console producer/consumer, ...) | `docker compose exec kafka-cli ...` |
| `init-topics`      | One-shot job that creates demo topics and writes sample messages   | runs once and exits                    |
| (agent HTTP)       | WarpStream agent status/metrics endpoint                           | http://localhost:8090/v1/status        |

> **Why not Confluent Control Center?** Control Center needs a Confluent Platform license
> and expects Confluent-specific internals (its own metrics topics and interceptors, plus
> ZooKeeper or KRaft). WarpStream is a diskless, stateless agent that only speaks the Kafka
> protocol, so Kafbat UI and Redpanda Console work better with it. Both are open source and
> cover what Control Center is used for in testing: topic configs, partitions, offsets,
> consumer lag, and browsing or producing messages.

---

## 1. How it works

```
 ┌────────────┐   Kafka protocol   ┌──────────────────────┐  metadata (HTTPS)  ┌─────────────────────┐
 │ kafka-ui   │ ─────────────────▶ │  warpstream (agent)  │ ─────────────────▶ │ WarpStream Cloud    │
 │ console    │   warpstream:9092  │  playground mode     │                    │ playground control  │
 │ kafka-cli  │                    │  data → local disk   │                    │ plane (temporary)   │
 └────────────┘                    └──────────────────────┘                    └─────────────────────┘
```

* `warpstream playground` starts an agent that keeps record data in local storage inside
  the container and registers a **free, temporary virtual cluster** in WarpStream Cloud for
  metadata. You don't need an account, but the machine **needs outbound internet access**.
* Playground clusters are **ephemeral and rate-limited**. Use them for functional testing,
  not benchmarks. Data is lost when the container is removed.
* Like a real broker, WarpStream advertises a single hostname to clients. This stack
  advertises `warpstream`, so every container on the `warpstream-net` network connects
  without extra setup.

---

## 2. Prerequisites

* Docker Engine 24+ (or Docker Desktop) with Docker Compose v2 (`docker compose`)
* Outbound HTTPS access to `*.warpstream.com` (playground control plane)
* Free host ports: `9092`, `8090`, `8081`, `8082`. You can change them in [`.env`](.env):

  ```dotenv
  WARPSTREAM_KAFKA_PORT=9092
  WARPSTREAM_HTTP_PORT=8090   # agent listens on 8080 inside the container
  KAFKA_UI_PORT=8081
  REDPANDA_CONSOLE_PORT=8082
  ```

---

## 3. Bring it up

```bash
docker compose up -d
```

Check status. Expect `init-topics` to show `Exited (0)` and everything else `Up`:

```bash
docker compose ps -a
```

Watch the topic initialisation:

```bash
docker compose logs -f init-topics
```

You should see `orders` (6 partitions, `retention.ms=86400000`), `customers` (3 partitions,
`cleanup.policy=compact`) and `events.raw` (1 partition) created, then 20 + 5 sample
messages written.

> For the first ~10 seconds the agent logs show `metadata error, retrying` /
> `no agents available in discovery` while it registers with the playground. That's normal.
> The init job waits for the agent to be ready.

### Open the WarpStream developer console (optional)

The agent prints a one-time login link to the playground cluster's web console:

```bash
docker compose logs warpstream | grep "developer console"
```

---

## 4. View topics and messages in the UI

### Kafbat UI: http://localhost:8081

1. Pick the cluster **warpstream-playground**.
2. **Topics** lists `orders`, `customers` and `events.raw`. Click a topic to see:
   * **Overview**: partitions, offsets, message count
   * **Messages**: browse or search records, with key, value, headers, partition, offset and timestamp
   * **Settings**: topic configuration (`retention.ms`, `cleanup.policy`, ...)
   * **Consumers**: consumer groups and lag
3. **Produce Message** (top right of a topic) writes a test record from the browser.
4. **+ Add a Topic** creates topics with custom partitions and configs.

### Redpanda Console: http://localhost:8082

* **Topics → orders → Messages** opens the message inspector with JSON pretty-printing and
  JavaScript filters (for example `return value.amount > 100`).
* The **Configuration** tab shows every topic config.
* Topics named `__ws_events__...` are WarpStream internal event topics (agent logs and
  metrics). You can hide them with the *Hide internal topics* toggle.

---

## 5. Write to topics from the command line

All commands run inside the `kafka-cli` container, which already has the Kafka tools on `PATH`.

**List / describe topics**

```bash
docker compose exec kafka-cli kafka-topics.sh --bootstrap-server warpstream:9092 --list
```

```bash
docker compose exec kafka-cli kafka-topics.sh --bootstrap-server warpstream:9092 --describe --topic orders
```

**Create a topic**

```bash
docker compose exec kafka-cli kafka-topics.sh --bootstrap-server warpstream:9092 --create --topic payments --partitions 4 --config retention.ms=3600000
```

**Produce interactively** (type `key:value` lines, Ctrl-C to exit)

```bash
docker compose exec -it kafka-cli kafka-console-producer.sh --bootstrap-server warpstream:9092 --topic orders --property parse.key=true --property key.separator=:
```

**Produce a batch of sample messages** (topic, count)

```bash
docker compose exec kafka-cli bash /scripts/produce.sh orders 500
```

**Consume from the beginning**

```bash
docker compose exec kafka-cli kafka-console-consumer.sh --bootstrap-server warpstream:9092 --topic orders --from-beginning --property print.key=true --property print.partition=true --timeout-ms 10000
```

**Consumer groups**

```bash
docker compose exec kafka-cli kafka-consumer-groups.sh --bootstrap-server warpstream:9092 --list
```

**Change a topic config**

```bash
docker compose exec kafka-cli kafka-configs.sh --bootstrap-server warpstream:9092 --alter --entity-type topics --entity-name orders --add-config retention.ms=172800000
```

Refresh the topic in the UI to see each change.

---

## 6. Connect applications running on your host (outside Docker)

The agent advertises the hostname `warpstream`. A client on your host that bootstraps from
`localhost:9092` gets `warpstream:9092` back in the metadata response, so your machine must
be able to resolve that name. Add it to your hosts file once:

```bash
echo "127.0.0.1 warpstream" | sudo tee -a /etc/hosts
```

Then point any Kafka client (Java, librdkafka, kcat, Striim, Kafka Connect, ...) at:

```
bootstrap.servers=localhost:9092      # or warpstream:9092
security.protocol=PLAINTEXT
```

Example with [kcat](https://github.com/edenhill/kcat):

```bash
echo 'k1:{"hello":"warpstream"}' | kcat -b localhost:9092 -t orders -P -K:
```

```bash
kcat -b localhost:9092 -t orders -C -o beginning -e -f 'p%p o%o key=%k value=%s\n'
```

> To run the client in a container instead, attach it to the network:
> `docker run --rm --network warpstream-net <image> ... --bootstrap-server warpstream:9092`

### WarpStream client tuning tips

WarpStream writes to object storage in batches, so latency profiles differ from Apache Kafka:

* Produce latency is roughly hundreds of milliseconds, not single-digit ms. Use larger
  batches (`linger.ms=100`, `batch.size=1000000`) for throughput.
* Set `client.id` to include `ws_az=<zone>` only in multi-AZ BYOC deployments. It isn't
  needed here.
* Transactions, idempotent producers, compacted topics and consumer groups are supported.

---

## 7. Health checks and troubleshooting

| Check | Command |
|---|---|
| Agent alive | `curl -s localhost:8090/v1/status` |
| Broker reachable | `docker compose exec kafka-cli kafka-broker-api-versions.sh --bootstrap-server warpstream:9092 \| head -1` |
| Agent logs | `docker compose logs -f warpstream` |
| Re-run topic seeding | `docker compose up init-topics` (idempotent: uses `--if-not-exists`) |

| Symptom | Cause / fix |
|---|---|
| `Bind for 0.0.0.0:8080 failed: port is already allocated` | Another service uses the port. Change it in `.env`. |
| UI shows the cluster offline right after startup | The agent is still registering with the playground. Wait 10–20 s and refresh. |
| `init-topics` exits with code 1 | No outbound internet, or the playground control plane is unreachable. Check `docker compose logs warpstream`. |
| Host client hangs or fails with `warpstream: nodename nor servname provided` | Add `127.0.0.1 warpstream` to `/etc/hosts` (section 6). |
| `Kafka Error 56 ... agentpool 500` repeated for minutes | Transient playground control-plane issue. Restart with `docker compose restart warpstream`. |

---

## 8. Tear down

Stop and remove containers and the network. Playground data is discarded.

```bash
docker compose down -v
```

---

## 9. Going beyond the playground

Playground mode is for quick tests. For a persistent cluster:

1. Create a free account at https://console.warpstream.com and create a **BYOC** virtual cluster.
2. Note the **Virtual Cluster ID**, **Agent Key** and **region**.
3. Replace the `warpstream` service `command:` with `agent` and add environment variables
   such as:

   ```yaml
   command: ["agent"]
   environment:
     WARPSTREAM_AGENT_KEY: aks_xxx
     WARPSTREAM_DEFAULT_VIRTUAL_CLUSTER_ID: vci_xxx
     WARPSTREAM_REGION: us-east-1
     WARPSTREAM_BUCKET_URL: s3://my-bucket?region=us-east-1   # or file:///data for local disk
     WARPSTREAM_ADVERTISE_HOSTNAME_STRATEGY: custom
     WARPSTREAM_ADVERTISE_HOSTNAME_CUSTOM: warpstream
   ```

The UIs and CLI need no changes because they still connect to `warpstream:9092`.

---

## Files

```
.
├── docker-compose.yml     # the stack
├── .env                   # host port overrides
├── scripts/
│   ├── init-topics.sh     # waits for agent, creates demo topics, seeds data
│   └── produce.sh         # produce N sample JSON messages to a topic
└── README.md
```
