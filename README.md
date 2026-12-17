# WarpStream (Kafka-compatible) local test stack

A Docker Compose environment for testing writes to Kafka topics on **WarpStream**, with a
**Schema Registry** for Avro and Protobuf, and a web UI (like Confluent Control Center)
where you can view topic configuration, schemas and messages.

| Service            | What it is                                                         | URL / address                          |
|--------------------|--------------------------------------------------------------------|----------------------------------------|
| `warpstream`       | WarpStream Agent in **playground** mode (the Kafka "broker")       | `warpstream:9092` (in Docker), `localhost:9092` (host) |
| (Schema Registry)  | WarpStream's **built-in Schema Registry**, run by the same agent. It has a Confluent-compatible REST API and supports **Avro and Protobuf** | `http://warpstream:8081` (in Docker), http://localhost:8081 (host) |
| `kafka-ui`         | [Kafbat UI](https://github.com/kafbat/kafka-ui): topics, configs, partitions, consumer groups, message browser, produce from the browser | http://localhost:8085 |
| `redpanda-console` | [Redpanda Console](https://github.com/redpanda-data/console): a second UI with a strong message inspector (filters, JSON/Avro/Protobuf decoding) | http://localhost:8082 |
| `kafka-cli`        | Apache Kafka 3.9 CLI tools (`kafka-topics.sh`, console producer/consumer, ...) | `docker compose exec kafka-cli ...` |
| `schema-tools`     | Confluent `kafka-avro-console-*` / `kafka-protobuf-console-*` tools plus `curl`, preset to use the registry | `docker compose exec schema-tools ...` |
| `init-topics`      | One-shot job that creates demo topics and writes sample messages   | runs once and exits                    |
| `init-schemas`     | One-shot job that registers demo schemas and writes Avro and Protobuf records | runs once after `init-topics`  |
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
 ┌──────────────┐  Kafka  :9092     ┌──────────────────────┐  metadata (HTTPS)  ┌─────────────────────┐
 │ kafka-ui     │ ────────────────▶ │  warpstream (agent)  │ ─────────────────▶ │ WarpStream Cloud    │
 │ console      │                   │  playground mode     │                    │ playground control  │
 │ kafka-cli    │  Schema Registry  │  ├ Kafka agent       │                    │ plane (temporary)   │
 │ schema-tools │ ────────────────▶ │  └ Schema Registry   │                    │                     │
 └──────────────┘  REST  :8081      └──────────────────────┘                    └─────────────────────┘
```

* `warpstream playground` starts an agent that keeps record data **in its own memory**
  (`-bucketURL` defaults to `mem://warpstream_playground`) and registers a **free, temporary virtual cluster** in WarpStream Cloud for
  metadata. You don't need an account, but the machine **needs outbound internet access**.
* Playground clusters are **ephemeral and rate-limited**. Use them for functional testing,
  not benchmarks. Data is lost when the container restarts, and the agent's memory grows
  with the data written. See [warpstream-dataflow.md](warpstream-dataflow.md) for how a
  write flows through the agent and control plane, compared with standard Kafka.
* **A playground cluster expires 12 hours after the agent starts.** From then on the agent
  can't write or read: its logs fill with `401::Unauthorized`, clients time out, and all
  topics, data and schemas are gone. Recreate the stack to get a new cluster (see
  [Playground expiry](#playground-expiry-12-hours)).
* `playground` also creates a **WarpStream Schema Registry** cluster and serves it from the
  same agent on the standard Schema Registry port `8081`. WarpStream's default is `9094`,
  and the compose file changes it with `-schemaRegistryPort 8081`. Its REST API is
  compatible with Confluent Schema Registry, so
  Confluent serializers, Kafbat UI and Redpanda Console work with it unchanged. You don't
  need a separate Schema Registry container.
* Like a real broker, WarpStream advertises a single hostname to clients. This stack
  advertises `warpstream`, so every container on the `warpstream-net` network connects
  without extra setup.

---

## 2. Prerequisites

* Docker Engine 24+ (or Docker Desktop) with Docker Compose v2 (`docker compose`)
* Outbound HTTPS access to `*.warpstream.com` (playground control plane)
* Free host ports: `9092`, `8081`, `8090`, `8085`, `8082`. These are the defaults. To
  change any of them, copy [`.env.example`](.env.example) to `.env` and edit it.
  Docker Compose reads `.env` automatically, and git ignores it:

  ```bash
  cp .env.example .env
  ```

  ```dotenv
  WARPSTREAM_KAFKA_PORT=9092
  WARPSTREAM_HTTP_PORT=8090   # agent listens on 8080 inside the container
  KAFKA_UI_PORT=8085
  REDPANDA_CONSOLE_PORT=8082
  SCHEMA_REGISTRY_PORT=8081   # standard Confluent Schema Registry port
  ```

---

## 3. Bring it up

```bash
docker compose up -d
```

Check status. Expect `init-topics` and `init-schemas` to show `Exited (0)` and everything
else `Up`:

```bash
docker compose ps -a
```

Watch the initialisation:

```bash
docker compose logs -f init-topics init-schemas
```

You should see:

* `orders` (6 partitions, `retention.ms=86400000`), `customers` (3 partitions,
  `cleanup.policy=compact`) and `events.raw` (1 partition), with 20 + 5 plain JSON messages
* `orders-avro` (3 partitions) and `customers-proto` (1 partition)
* Schemas registered as `orders-avro-value` (Avro, id 1, compatibility `BACKWARD`) and
  `customers-proto-value` (Protobuf, id 2), then 10 Avro and 3 Protobuf records written

> For the first ~10 seconds the agent logs show `metadata error, retrying` /
> `no agents available in discovery` while it registers with the playground. That's normal.
> The init job waits for the agent to be ready.

### Playground expiry (12 hours)

Each playground cluster lives for **12 hours from agent start**. After that the control
plane rejects the agent (`401::Unauthorized`), and produce, consume and topic commands fail
or time out. Stopping and starting the agent doesn't bring old data back, because every
start creates a **new, empty** playground cluster.

**Check how long the current cluster has been up:**

```bash
docker inspect -f '{{.State.StartedAt}}' warpstream
```

**Check whether it has already expired** (any count above 0 means it has):

```bash
docker logs warpstream --since 10m 2>&1 | grep -c '401::Unauthorized'
```

**Get a fresh cluster.** This recreates the agent and re-runs `init-topics` and
`init-schemas`:

```bash
docker compose up -d --force-recreate
```

Topics you created yourself, such as a Striim target topic, must be created again
afterwards. To have them created automatically, add them to
[`scripts/init-topics.sh`](scripts/init-topics.sh). For anything that must run longer
than 12 hours, use a BYOC cluster (see [section 12](#12-going-beyond-the-playground)).

### Open the WarpStream developer console (optional)

The agent prints a one-time login link to the playground cluster's web console:

```bash
docker compose logs warpstream | grep "developer console"
```

---

## 4. View topics and messages in the UI

### Kafbat UI: http://localhost:8085

1. Pick the cluster **warpstream-playground**.
2. **Topics** lists the demo topics. Click a topic to see:
   * **Overview**: partitions, offsets, message count
   * **Messages**: browse or search records, with key, value, headers, partition, offset and timestamp
   * **Settings**: topic configuration (`retention.ms`, `cleanup.policy`, ...)
   * **Consumers**: consumer groups and lag
3. **Produce Message** (top right of a topic) writes a test record from the browser.
4. **+ Add a Topic** creates topics with custom partitions and configs.
5. **Schema Registry** (left menu) lists subjects, versions, schema text and compatibility
   level. You can also create or evolve schemas there.
6. To read Avro or Protobuf topics (`orders-avro`, `customers-proto`), open **Messages** and
   set **Value Serde** to **`SchemaRegistry`**. Kafbat may default to `String`, which shows
   the raw binary.

### Redpanda Console: http://localhost:8082

* **Topics → orders → Messages** opens the message inspector with JSON pretty-printing and
  JavaScript filters (for example `return value.amount > 100`).
* The **Configuration** tab shows every topic config.
* **Schema Registry** (left menu) lists subjects, versions and compatibility. Avro and
  Protobuf messages in `orders-avro` and `customers-proto` are decoded automatically
  using the registry.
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

## 6. Schema Registry

WarpStream's Schema Registry is served by the agent at **http://localhost:8081** (host)
or **http://warpstream:8081** (containers). This is the standard Confluent Schema Registry
port, so pipelines and connectors that assume `:8081` work without changes. It implements the Confluent Schema Registry REST
API, so use it anywhere a `schema.registry.url` is expected.

> **Supported formats: `AVRO` and `PROTOBUF`.** JSON Schema isn't supported: registering a
> `JSON` schema returns `422 schema type JSON not supported`. Check with
> `curl localhost:8081/schemas/types`.

Demo schemas live in [`schemas/`](schemas):

| File | Format | Subject | Topic |
|---|---|---|---|
| [`schemas/order.avsc`](schemas/order.avsc) | Avro | `orders-avro-value` | `orders-avro` |
| [`schemas/customer.proto`](schemas/customer.proto) | Protobuf | `customers-proto-value` | `customers-proto` |

Subjects follow the default **TopicNameStrategy** (`<topic>-key` / `<topic>-value`).

> **Port note.** `docker compose ps` shows `8081/tcp` on the `schema-tools` container. That
> port is only declared by the Confluent image and isn't published: `schema-tools` is a CLI
> toolbox running `sleep infinity`, not a registry. The registry itself is the `warpstream`
> container's `0.0.0.0:8081->8081/tcp`. Inside the agent, Tableflow's internal HTTP server
> also defaults to 8081, so the compose file moves it to `8071` with
> `-tableflowInternalHTTPPort 8071`.

### REST API examples (from the host)

**List subjects / supported types**

```bash
curl -s localhost:8081/subjects
```

```bash
curl -s localhost:8081/schemas/types
```

**Get the latest version of a subject**

```bash
curl -s localhost:8081/subjects/orders-avro-value/versions/latest
```

**Register a new schema**

```bash
curl -s -X POST -H "Content-Type: application/vnd.schemaregistry.v1+json" --data '{"schema":"{\"type\":\"record\",\"name\":\"Payment\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"},{\"name\":\"amount\",\"type\":\"double\"}]}"}' localhost:8081/subjects/payments-value/versions
```

**Test compatibility before evolving a schema.** This candidate adds a field with no default,
which breaks `BACKWARD`, so the response is `{"is_compatible":false}`:

```bash
curl -s -X POST -H "Content-Type: application/vnd.schemaregistry.v1+json" --data '{"schema":"{\"type\":\"record\",\"name\":\"Order\",\"namespace\":\"com.example.orders\",\"fields\":[{\"name\":\"orderId\",\"type\":\"long\"},{\"name\":\"newField\",\"type\":\"string\"}]}"}' localhost:8081/compatibility/subjects/orders-avro-value/versions/latest
```

**Get / set compatibility**

```bash
curl -s localhost:8081/config/orders-avro-value
```

```bash
curl -s -X PUT -H "Content-Type: application/vnd.schemaregistry.v1+json" --data '{"compatibility":"FULL"}' localhost:8081/config/orders-avro-value
```

### Produce and consume with schemas

The `schema-tools` container has the Confluent schema-aware console clients and the schema
files mounted at `/schemas`.

**Produce Avro** (one JSON-encoded record per line, Ctrl-C to exit)

```bash
docker compose exec -it schema-tools kafka-avro-console-producer --bootstrap-server warpstream:9092 --topic orders-avro --property schema.registry.url=http://warpstream:8081 --property value.schema.file=/schemas/order.avsc
```

Sample input line:

```json
{"orderId":101,"customerId":"cust-9","amount":42.5,"currency":"EUR","status":"PAID","createdAt":1765700000000}
```

**Consume Avro (decoded)**

```bash
docker compose exec schema-tools kafka-avro-console-consumer --bootstrap-server warpstream:9092 --topic orders-avro --from-beginning --property schema.registry.url=http://warpstream:8081 --property print.key=true --key-deserializer org.apache.kafka.common.serialization.StringDeserializer --timeout-ms 10000
```

**Produce / consume Protobuf**

```bash
docker compose exec -it schema-tools kafka-protobuf-console-producer --bootstrap-server warpstream:9092 --topic customers-proto --property schema.registry.url=http://warpstream:8081 --property value.schema.file=/schemas/customer.proto
```

```bash
docker compose exec schema-tools kafka-protobuf-console-consumer --bootstrap-server warpstream:9092 --topic customers-proto --from-beginning --property schema.registry.url=http://warpstream:8081 --timeout-ms 10000
```

By default the Confluent producers **auto-register** the schema if it's new. To enforce
"register first, then produce" (common in production), add
`--property auto.register.schemas=false --property use.latest.version=true`, which is what
`init-schemas.sh` does.

### Application client settings

```properties
bootstrap.servers=localhost:9092
schema.registry.url=http://localhost:8081
key.serializer=org.apache.kafka.common.serialization.StringSerializer
value.serializer=io.confluent.kafka.serializers.KafkaAvroSerializer   # or ...protobuf.KafkaProtobufSerializer
```

---

## 7. Connect applications running on your host (outside Docker)

The agent advertises the hostname `warpstream`. A client on your host that bootstraps from
`localhost:9092` gets `warpstream:9092` back in the metadata response, so your machine must
be able to resolve that name. Add it to your hosts file once:

```bash
echo "127.0.0.1 warpstream" | sudo tee -a /etc/hosts
```

Then point any Kafka client (Java, librdkafka, kcat, Striim, Kafka Connect, ...) on **this
machine** at the settings below. For clients on **another machine**, such as Striim on an
AWS VM, see [section 8](#8-connect-striim-or-any-client-on-a-remote-vm-eg-aws-ec2).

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

## 8. Connect Striim (or any client) on a remote VM, e.g. AWS EC2

> Striim and WarpStream on the **same VM**? Skip to
> [Option C](#option-c-striim-and-warpstream-on-the-same-vm).

### Symptom

When you test a Striim Kafka connection profile, it fails with:

```
Connection Failed
Root Cause: Connection timeout without authentication. This typically indicates
network connectivity issues or broker unavailability
```

Other clients report `UnknownHostException: warpstream`,
`Error connecting to node warpstream:9092`, or
`Topic ... not present in metadata after 60000 ms`.

### Why it happens

A Kafka client connects in **two steps**:

1. It contacts the **bootstrap** address you configured (for example `<some-ip>:9092`).
2. The broker replies with **the address to use from now on**, and the client reconnects
   there for every produce and fetch.

WarpStream always replies **`warpstream:9092`**. A remote VM usually fails in one of two
independent ways, and **both** must be fixed:

| Problem | Why |
|---|---|
| **Name** | The VM can't resolve `warpstream`, so step 2 fails and the client times out. |
| **Route** | The VM can't reach the Docker host at all. A laptop behind a home or office router can't be reached from AWS, whatever the name resolves to. |

> **Why not advertise an IP instead of `warpstream`?** The agent also uses the advertised
> name for an internal self-check on port **8080**. If host port 8080 isn't the agent's
> (this stack publishes it on `8090`, and 8080 is often taken), the agent crashes with
> `failed to reach itself after 10 attempts ... got 404`. Keep advertising `warpstream`
> and make that name resolve on each remote client.

### Option A: quick test from a laptop, using a reverse SSH tunnel

No AWS changes needed. The laptop opens the connection out to the VM, and the VM reaches
the laptop's ports back through it.

1. **On the laptop** running this stack, open a reverse tunnel and keep it running:

   ```bash
   ssh -N -o ServerAliveInterval=30 -R 9092:localhost:9092 -R 8081:localhost:8081 ec2-user@<striim-vm-address>
   ```

2. **On the Striim VM**, point the advertised name at the tunnel:

   ```bash
   echo "127.0.0.1 warpstream" | sudo tee -a /etc/hosts
   ```

3. Configure Striim (see [Striim settings](#striim-settings)) with
   Schema Registry URL `http://localhost:8081`.

Caveats:

* This needs SSH access from the laptop to the VM (security group inbound 22).
* The tunnel ports bind to the VM's loopback only. If **Striim runs in a Docker container**
  on the VM, `127.0.0.1` is the container itself. Run the Striim container with
  `--network host`, or set `GatewayPorts clientspecified` in the VM's `sshd_config`, use
  `-R 0.0.0.0:9092:localhost:9092 ...`, and map `warpstream` to the VM's Docker bridge IP.
* Throughput and latency depend on the laptop's uplink. Use this for functional tests only.

### Option B: run the stack in AWS (recommended)

Run this compose stack on an EC2 instance in the **same VPC** as Striim, or on the Striim
VM itself.

1. **On the WarpStream EC2 instance** (needs Docker and outbound internet for the playground):

   ```bash
   git clone https://github.com/vivekmurugesan-striim/kafka-warpstream.git && cd kafka-warpstream && docker compose up -d
   ```

2. **Security group** of that instance: allow inbound **TCP 9092** (Kafka) and **TCP 8081**
   (Schema Registry) **only from the Striim VM's security group or private IP**. Kafka here
   has no authentication, so never open these ports to `0.0.0.0/0`.

3. **On the Striim VM**, map the advertised name to the instance's private IP:

   ```bash
   echo "<warpstream-ec2-private-ip> warpstream" | sudo tee -a /etc/hosts
   ```

   If the stack runs on the Striim VM itself, use `127.0.0.1` instead.

4. Configure Striim (below) with Schema Registry URL `http://warpstream:8081`.

> Don't port-forward 9092 or 8081 on a home or office router to make a laptop reachable
> from AWS. That exposes an unauthenticated Kafka cluster and Schema Registry to the internet.

### Option C: Striim and WarpStream on the same VM

With both on one VM there's no route problem, because Docker publishes WarpStream's ports
on the VM itself. Only the **name** needs fixing. First check how Striim runs:

**Striim as a process on the VM** (a `java` process, typically under `/opt/striim`):

```bash
ps -ef | grep -i [s]triim
```

**Striim in a Docker container** (a container appears here):

```bash
docker ps --format '{{.Names}}\t{{.Image}}' | grep -i striim
```

#### C1: Striim installed directly on the VM

Point the advertised name at localhost:

```bash
echo "127.0.0.1 warpstream" | sudo tee -a /etc/hosts
```

| Property | Value |
|---|---|
| Broker Address | `warpstream:9092`, or `localhost:9092` (this now works too) |
| Authentication Type | None |
| Schema Registry URL | `http://localhost:8081` |

You don't need to restart Striim; the JVM picks up the new hosts entry on the next lookup.

#### C2: Striim running in a Docker container on the VM

Inside a container, `127.0.0.1` is the container itself, so the hosts entry above doesn't
help. Attach the Striim container to the stack's network instead. Docker's DNS then
resolves `warpstream` directly:

```bash
docker network connect warpstream-net <striim-container-name>
```

| Property | Value |
|---|---|
| Broker Address | `warpstream:9092` |
| Authentication Type | None |
| Schema Registry URL | `http://warpstream:8081` |

`docker network connect` lasts until the container is recreated. If Striim runs from its own
compose file, make it permanent there (start this stack first so the network exists):

```yaml
networks:
  default:
    name: warpstream-net
    external: true
```

#### Watch for port clashes with Striim's built-in Kafka

Striim ships its own Kafka for persistent streams, and it also defaults to port **9092**. If
it's running, either `warpstream` can't publish 9092, or Striim connects to the wrong
broker. Check who owns the ports. Expect only `docker-proxy`, not a Striim `java` process:

```bash
sudo ss -ltnp | grep -E ':(9092|8081)\b'
```

Also check the stack: `warpstream` should show `0.0.0.0:9092->9092/tcp` and
`0.0.0.0:8081->8081/tcp`.

```bash
docker compose ps warpstream
```

If Striim's Kafka holds 9092, **don't just change WarpStream's host port** (for example
`WARPSTREAM_KAFKA_PORT=19092`). The broker still tells clients to reconnect to
`warpstream:9092`, which on this VM is Striim's Kafka, so Striim would bootstrap on 19092 and
then talk to the wrong broker. Pick one of these instead:

* **Stop Striim's built-in Kafka** if you don't use Striim persistent streams. That frees
  9092 for WarpStream. Then recreate the stack so it can publish the port:

  ```bash
  docker compose up -d --force-recreate
  ```

* **Run Striim in a container on `warpstream-net` (C2).** Containers on that network reach
  `warpstream:9092` directly and never touch the VM's port 9092, so both Kafkas can coexist.
  Set WarpStream's host port to something free (for example `WARPSTREAM_KAFKA_PORT=19092`
  in `.env`, copied from `.env.example`) so the stack can start.

> Recreating the `warpstream` container starts a **new playground cluster**, so topics,
> data and schemas are reset. The init jobs re-create the demo topics and schemas.

#### Verify on the VM

For C2, run these inside the Striim container (`docker exec -it <striim-container-name> bash`).

**1. Name resolves.** Expect `127.0.0.1 warpstream` (C1) or a `172.x.x.x` address (C2):

```bash
getent hosts warpstream
```

**2. Kafka port reachable:**

```bash
nc -vz warpstream 9092
```

**3. Schema Registry answers** (expect a JSON list of subjects):

```bash
curl -s http://warpstream:8081/subjects
```

**4. Full metadata round trip (C1).** This uses a throwaway Kafka CLI container on the host
network, so the VM doesn't need Kafka tools installed. Expect a line starting
`warpstream:9092 (id: ...) -> (`:

```bash
docker run --rm --network host --add-host warpstream:127.0.0.1 apache/kafka:3.9.1 /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:9092 | head -1
```

If steps 1–4 pass and Striim's **Test Connection** still times out, Striim is probably
running in a container (use C2), or it's reaching a different broker on 9092 (see port
clashes above).

### Verify from the Striim VM before testing in Striim

Run these on the Striim VM. If all three pass, the Striim connection test will pass too.

**1. Name resolves** (expect the tunnel or EC2 IP):

```bash
getent hosts warpstream
```

**2. Kafka port reachable:**

```bash
nc -vz warpstream 9092
```

**3. Schema Registry answers** (expect a JSON list such as `["customers-proto-value","orders-avro-value"]`):

```bash
curl -s http://warpstream:8081/subjects
```

If the VM has the Kafka CLI tools, this also confirms step 2 of the connection, the
metadata round trip. Expect a line starting `warpstream:9092 (id: ...) -> (`:

```bash
kafka-broker-api-versions.sh --bootstrap-server warpstream:9092 | head -1
```

| Result | Meaning / fix |
|---|---|
| `getent` prints nothing | The `/etc/hosts` entry is missing or misspelled on the Striim VM. |
| `nc` times out | No route: the tunnel is down (Option A), or the security group or NACL blocks 9092 (Option B). |
| `nc` refused | The route works but nothing listens. Check `docker compose ps` on the WarpStream host, and the `ssh -R` session. |
| `nc` OK, Striim still times out | Striim was given an IP or other bootstrap address and still can't resolve `warpstream`. Fix the hosts entry on the machine **running the Striim server**, not on the machine running the browser. |
| `curl` returns 404 or HTML | Something else holds port 8081 on the WarpStream host. See [section 6](#6-schema-registry). |

### Striim settings

Kafka connection profile, KafkaReader or KafkaWriter:

| Property | Value |
|---|---|
| Broker Address | `warpstream:9092` |
| Authentication Type | None (plaintext, no SASL/SSL) |
| Schema Registry URL (Avro formatter/parser) | `http://warpstream:8081`, or `http://localhost:8081` with Option A |
| Additional connection config (optional) | `{"request.timeout.ms":"60000"}` |

WarpStream's produce latency is hundreds of milliseconds, not single-digit. A longer
`request.timeout.ms` and larger batches (`linger.ms`, `batch.size`) suit it better than
Apache Kafka defaults. Timeouts won't fix name or route problems, though, so pass the
three checks above first.

---

## 9. Performance testing and tuning

> **Playground mode is not for benchmarks.** The agent logs *"Playground accounts are
> heavily ratelimited, do not use for benchmarking"*, and its metadata lives in WarpStream's
> playground control plane (`regional.metadata.playground.us-east1.gcp.warpstream.com`),
> possibly far from your VM. Use the numbers below to compare **settings** with each other,
> not to compare WarpStream with another Kafka in absolute terms.
>
> Clusters also **expire 12 hours after agent start**. Before each test run, recreate the
> stack (`docker compose up -d --force-recreate`) and re-create your test topics, so a
> run never crosses the expiry. See [Playground expiry](#playground-expiry-12-hours).

### Why default Kafka client settings are slow on WarpStream

* WarpStream acknowledges a produce request only after the data is **durably stored** in
  object storage (in the agent's memory in playground mode) and committed to the control
  plane ([diagrams](warpstream-dataflow.md)). Each
  request takes hundreds of milliseconds, versus a few milliseconds for a Kafka broker
  writing to its local disk.
* The Kafka producer defaults to **16 KB batches** (`batch.size=16384`), **no linger**
  (`linger.ms=0`; 5 ms from Kafka 4.0) and at most **5 in-flight requests** per
  connection. With slow requests that caps one partition at a few hundred KB/s.
* Throughput comes from **bigger batches** and **more partitions written in parallel**.
  It doesn't come from lower latency.

### Run the benchmark

[`scripts/perf-test.sh`](scripts/perf-test.sh) runs `kafka-producer-perf-test.sh` in
three scenarios and prints a summary table. It creates and then deletes its own topics.

| Scenario | Producer settings | Partitions |
|---|---|---|
| A | Kafka defaults | 1 |
| B | Tuned batching (`linger.ms=100 batch.size=1048576 buffer.memory=268435456 max.request.size=16777216 compression.type=lz4`) | 1 |
| C | Tuned batching | `PARTITIONS` (12) |

**Against this stack:**

```bash
docker compose exec kafka-cli bash /scripts/perf-test.sh
```

**Against another cluster**, e.g. Confluent on the same VM, for a like-for-like baseline
(run from the repo root on a Linux host):

```bash
docker run --rm --network host -v "$PWD/scripts:/scripts:ro" -e BOOTSTRAP=localhost:9092 apache/kafka:3.9.1 bash /scripts/perf-test.sh
```

**Tune the run with environment variables:**

```bash
docker compose exec -e RECORDS=500000 -e RECORD_SIZE=1024 -e PARTITIONS=24 -e SCENARIOS=BC kafka-cli bash /scripts/perf-test.sh
```

| Variable | Default | Meaning |
|---|---|---|
| `BOOTSTRAP` | `warpstream:9092` | Bootstrap servers |
| `RECORD_SIZE` | `300` | Bytes per record. Match your real average message size |
| `BASELINE_RECORDS` | `20000` | Records for scenario A (slow, so kept small) |
| `RECORDS` | `200000` | Records for scenarios B and C |
| `PARTITIONS` | `12` | Partitions for scenario C |
| `ACKS` | `all` | Producer `acks` |
| `TUNED_PROPS` | see table above | Producer properties for B and C |
| `SCENARIOS` | `ABC` | Which scenarios to run |
| `CLEANUP` | `true` | Delete the benchmark topics afterwards |
| `KAFKA_HEAP_OPTS` | `-Xmx1G` | Producer JVM heap. Must be larger than `buffer.memory` (256 MB when tuned) |

If a scenario fails (for example the producer runs out of memory), the script prints the
error, shows the scenario as `FAILED` in the summary and carries on
with the next one.

**Example results**: laptop → playground (`us-east1`), 300 B records, `acks=all`.
Absolute numbers vary between runs and are limited by the playground; the ratios are the
point.

| Scenario | records/sec | MB/sec | p99 latency |
|---|---|---|---|
| A: defaults, 1 partition | ~420–460 | 0.13 | ~43–47 s (queueing) |
| B: tuned, 1 partition | ~26,000 | 7.5 | ~6 s |
| C: tuned, 12 partitions, 200k records | ~45,000 | 12.8 | ~3.6 s |
| C: tuned, 12 partitions, 500k records | ~103,000 | 29.4 | ~2.8 s |

Tuning alone gives a **~60× speedup** on a single partition, and adding partitions
multiplies that. Longer runs score higher because the producer ramp-up is amortised.

### Applying this to Striim (KafkaWriter)

Striim's KafkaWriter does its own batching and keeps only a few small batches in flight per
writer, so **producer settings in `KafkaConfig` made no measurable difference** in our tests.
What raised throughput was running several KafkaWriter targets in parallel, with the
stream split by key. Roughly in order of impact:

1. **Split the stream across several KafkaWriter targets.** One routing CQ per writer
   (`WHERE TO_LONG(s.data[0]) % N = i` on the primary key), each writing to its own
   `Global.WAEvent` stream and target, all targets writing to the same topic. 4 writers
   took a pipeline from ~1k to ~4.2k records/s on the test VM.
2. **Pre-create the topic and set `AutoCreateTopic: false`.** A playground reset or expiry
   empties the cluster, and auto-create then makes a 1-partition topic. 12 partitions were
   enough; 48 didn't help.

   ```bash
   docker compose exec kafka-cli kafka-topics.sh --bootstrap-server warpstream:9092 --create --topic TransPerfTest --partitions 12
   ```

3. **Keep memory bounded:** about 64 MB `buffer.memory` per writer, and a Striim heap
   (`-Xmx`) that leaves room for Oracle and the agent, which keeps playground data in RAM.
4. **Commit less often** (`CommitPolicy: 'EventCount=500000;Interval=30s'`), since each
   commit waits for in-flight data.

The full parameter-by-parameter comparison with a standard Kafka setup, the tested TQL
pattern and how to find what limits a run are in
[warpstream-dataflow.md, section 9](warpstream-dataflow.md#9-configuring-a-striim-app-to-write-to-warpstream).

### Find what limits a pipeline

If `perf-test.sh` is fast on a VM but a pipeline on the same VM is not, look at what the
agent is serving while the pipeline runs. [`scripts/ws-sample.sh`](scripts/ws-sample.sh)
reads the agent's metrics twice and prints the Schema Registry and Produce calls per
second, with their average latency. Run it on the Docker host:

```bash
bash scripts/ws-sample.sh 60
```

```
Type      Operation                              calls/sec    avg ms/call
SR        subjects.lookup_schema                       2.5          361.6
KAFKA     Produce                                      0.7          532.1
```

Calls per second × average milliseconds per call close to 1000 means a client spends
almost all its time waiting on that operation. For example, 7 calls/s × 140 ms.

**Schema Registry calls made by producers are slow in playground mode.** Measured from
inside the Docker network, with the control plane in `us-east1`:

| Registry call | Made by | Time per call |
|---|---|---|
| `GET /schemas/ids/{id}`: schema by ID | Consumers | ~5 ms (answered by the agent) |
| `POST /subjects/{subject}`: look up a schema's ID | Producers | ~370 ms |
| `POST /subjects/{subject}/versions`: register | Producers | ~420 ms |
| `GET /subjects` | Tools | ~330 ms |

A Confluent Schema Registry on the same host answers these in about a millisecond. So a
writer that formats Avro through the registry, such as Striim's `AvroFormatter` with a
registry connection profile, can be capped by registry round trips if it calls the
registry often, however well the producer is tuned. To check:

* Run `ws-sample.sh` during the pipeline run and look for `SR` rows.
* Run a copy of the pipeline that doesn't use the registry (for example
  `JSONFormatter`) against a new topic with the same partitions. If it is much faster,
  the registry is the limit.

In our Striim runs it wasn't: Striim looked the schema up once and cached it, and no `SR`
rows appeared during steady writes. If it is in yours, a BYOC cluster with its control
plane in a region near the VM shortens each call. For a like-for-like comparison with a Confluent setup that used a local Confluent
Schema Registry, use the same kind of local registry for the WarpStream run too.

### What a fair comparison with Apache Kafka or Confluent needs

| | This playground stack | Production-like WarpStream test |
|---|---|---|
| Cluster | Playground: rate-limited, temporary | **BYOC** virtual cluster (see [section 12](#12-going-beyond-the-playground)) |
| Control plane | `us-east1` (GCP) | Region closest to the VM |
| Storage | In the agent's memory (`mem://`) | **S3 bucket in the same region** as the agents (S3 Express One Zone for lower latency) |
| Agent resources | Shares a VM with the database and Striim | Dedicated vCPUs and memory, ideally a separate instance |
| Durability | Ack after durable write | Same. Compare against a **replicated** Kafka cluster (`acks=all`, RF=3), not a single local broker |

S3 doesn't make WarpStream faster than the playground's in-memory storage; it adds latency.
What a BYOC + S3 setup removes are the playground's rate limits and remote control
plane, so you measure what you'd run in production. Expect produce latency of a few
hundred milliseconds even then. Report **throughput, p50/p99 end-to-end latency and
cost per GB** together.

---

## 10. Health checks and troubleshooting

| Check | Command |
|---|---|
| Agent alive | `curl -s localhost:8090/v1/status` |
| Broker reachable | `docker compose exec kafka-cli kafka-broker-api-versions.sh --bootstrap-server warpstream:9092 \| head -1` |
| Schema Registry up | `curl -s localhost:8081/subjects` |
| Agent logs | `docker compose logs -f warpstream` |
| Re-run topic seeding | `docker compose up init-topics` (idempotent: uses `--if-not-exists`) |
| Re-run schema seeding | `docker compose up init-schemas` (re-registering an identical schema returns the same id) |

| Symptom | Cause / fix |
|---|---|
| `Bind for 0.0.0.0:8080 failed: port is already allocated` | Another service uses the port. Copy `.env.example` to `.env` and change it there. |
| `localhost:8081/subjects` returns 404 or HTML | Something else (often a UI, or a stack started before this change) holds host port 8081. Run `docker compose ps` and check that `8081` is published by `warpstream`. |
| UI shows the cluster offline right after startup | The agent is still registering with the playground. Wait 10–20 s and refresh. |
| `init-topics` exits with code 1 | No outbound internet, or the playground control plane is unreachable. Check `docker compose logs warpstream`. |
| Host client hangs or fails with `warpstream: nodename nor servname provided` | Add `127.0.0.1 warpstream` to `/etc/hosts` (section 7). |
| Striim: `Connection timeout without authentication` / remote client `UnknownHostException: warpstream` | The remote machine can't resolve or reach `warpstream:9092`. See [section 8](#8-connect-striim-or-any-client-on-a-remote-vm-eg-aws-ec2). |
| Agent crashes with `failed to reach itself after 10 attempts ... got 404` | The advertised hostname was changed from `warpstream`. Revert it, and make remote clients resolve `warpstream` instead (section 8). |
| `422 schema type JSON not supported` | WarpStream Schema Registry supports Avro and Protobuf only. Use one of those. |
| `409` / `is_compatible: false` when registering | The new schema breaks the subject's compatibility level. Add defaults, or change the level with `PUT /config/<subject>`. |
| Kafbat shows Avro or Protobuf values as garbled text | Set **Value Serde** to `SchemaRegistry` in the Messages tab. |
| Striim / producer throughput far below Kafka (e.g. hundreds of records/s) | Default producer batching on few partitions, plus playground limits. See [section 9](#9-performance-testing-and-tuning). |
| `perf-test.sh` scenario shows `FAILED` with `java.lang.OutOfMemoryError: Java heap space` | The producer heap is smaller than `buffer.memory`. Raise it, e.g. `-e KAFKA_HEAP_OPTS=-Xmx2G`, or lower `buffer.memory` in `TUNED_PROPS`. |
| Pipeline with an Avro formatter stays around 1k records/s after tuning | Possibly waiting on Schema Registry calls. See [Find what limits a pipeline](#find-what-limits-a-pipeline). |
| `init-schemas` stays in `Created` | It waits for `init-topics` to succeed. Check `docker compose logs init-topics`. |
| Everything worked, then produce or consume fails or times out, and the agent logs `401::Unauthorized` (`PollJobs`, `NewFile`, `error allocating file ID`) | The playground cluster expired, 12 hours after agent start. Run `docker compose up -d --force-recreate` and re-create your own topics. See [Playground expiry](#playground-expiry-12-hours). |
| `Kafka Error 56 ... agentpool 500` repeated for minutes | Transient playground control-plane issue. Restart with `docker compose restart warpstream`. |

---

## 11. Tear down

Stop and remove containers and the network. Playground data and schemas are discarded.

```bash
docker compose down -v
```

---

## 12. Going beyond the playground

Playground mode is for quick tests: clusters are rate-limited and expire after 12 hours.
For a persistent cluster:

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

For Schema Registry outside the playground, create a **Schema Registry** virtual cluster in
the WarpStream console and run a Schema Registry agent for it (see WarpStream's Schema
Registry docs). Then point `KAFKA_CLUSTERS_0_SCHEMAREGISTRY`, `SCHEMAREGISTRY_URLS` and
`SCHEMA_REGISTRY_URL` in `docker-compose.yml` at that agent.

---

## Files

```
.
├── docker-compose.yml     # the stack
├── .env.example           # host port overrides: copy to .env (git-ignored) to change ports
├── .gitignore
├── schemas/
│   ├── order.avsc         # Avro schema   -> subject orders-avro-value
│   └── customer.proto     # Protobuf      -> subject customers-proto-value
├── scripts/
│   ├── init-topics.sh     # waits for agent, creates demo topics, seeds data
│   ├── init-schemas.sh    # registers schemas, sets compatibility, seeds Avro/Protobuf data
│   ├── perf-test.sh       # producer benchmark: defaults vs tuned batching vs partitions
│   ├── produce.sh         # produce N sample JSON messages to a topic
│   └── ws-sample.sh       # agent metrics sampler: registry and produce calls/s and latency
├── warpstream-dataflow.md  # diagrams: WarpStream playground vs Kafka write/read path
└── README.md
```
