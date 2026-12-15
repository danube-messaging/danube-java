# Danube-java client

The Java client library for interacting with Danube Messaging Broker platform.

[Danube](https://github.com/danube-messaging/danube) is an open-source **distributed** Messaging platform written in Rust. Consult [the documentation](https://danube-docs.dev-state.com/) for supported concepts and the platform architecture.

## Features

### 📤 Producer Capabilities

- **Basic Messaging** - Send messages with byte payloads and optional key-value attributes
- **Partitioned Topics** - Distribute messages across multiple partitions (auto-discovered or fixed via `withPartitions(...)`)
- **Reliable Dispatch** - Guaranteed message delivery with WAL + cloud storage persistence (`withReliableDispatch()` / `DispatchStrategy.RELIABLE`)
- **Request-Reply** - Built-in `client.requestReply(...)` correlation helper using `x-danube-correlation-id` and `x-danube-reply-to`
- **Schema Integration** - Type-safe messaging with automatic validation (Bytes, String, Number, Avro, JSON Schema)

### 📥 Consumer Capabilities

- **Flexible Subscriptions** - Four subscription types for different use cases:
  - **Exclusive** - Single active consumer, guaranteed ordering
  - **Shared** - Load balancing across multiple consumers, parallel processing
  - **Failover** - High availability with automatic standby promotion
  - **Key-Shared** - Per-key ordering with multi-consumer parallelism; messages with the same routing key always go to the same consumer
- **Key Filtering** - In Key-Shared mode, subscribe to a subset of routing keys with glob patterns
- **Initial Position** - Start new subscriptions at `InitialPosition.LATEST` (default) or `InitialPosition.EARLIEST` (retained history on reliable topics)
- **Message Acknowledgment** - Reliable message processing with `ack`, `nack` (with optional delay/reason), and `deliveryCount` tracking
- **Graceful Close** - `consumer.close()` notifies the broker (`CloseConsumer`) so standby failover/exclusive consumers can take over immediately
- **Long-Running Task & Agent Primitives** - Visibility lease extension (`extendLease`), incremental checkpoints (`reportProgress`), task-tree cancellation (`cancelTaskTree`), and `x-danube-*` message metadata helpers
- **Partitioned Consumption** - Automatic handling of messages from all partitions
- **Message Attributes** - Access metadata, `deliveryCount()`, and standard `ATTR_*` helpers on `StreamMessage`

### 🔐 Schema Registry

- **Schema Management** - Register, list (`listSubjects`), version, retrieve (`getSubjectVersion`) and delete (`deleteSchemaVersion`, `deleteSubject`: soft by default) schemas (JSON Schema, Avro)
- **Compatibility Checking** - Validate schema evolution (Backward, Forward, Full, None modes)
- **Type Safety** - Automatic validation against registered schemas
- **Schema Evolution** - Safe schema updates with compatibility enforcement

### 🏗️ Client Features

- **Virtual Threads** - Built on Project Loom for efficient I/O without blocking platform threads
- **Reactive API** - `Flow.Publisher<StreamMessage>` receive API (Java standard)
- **Connection Pooling & Channel Helpers** - Shared gRPC channels plus `resolveTopicBroker`, `getBrokerChannel`, and `getServiceChannel`
- **TLS / mTLS** - Secure connections with custom CA and client certificates
- **JWT Authentication** - Static JWT token (`withToken`) and dynamic runtime token refresh (`withTokenSupplier`), plus `withInternalBroker`
- **Topic Namespaces** - Organize topics with namespace structure (`/namespace/topic-name`)

## Installation

### Maven

```xml
<dependency>
    <groupId>com.danube-messaging</groupId>
    <artifactId>danube-client</artifactId>
    <version>0.7.0</version>
</dependency>
```

### Gradle

```groovy
implementation 'com.danube-messaging:danube-client:0.7.0'
```

**Requirements:** Java 21 or later.

## Example Usage

Check out the [example files](https://github.com/danube-messaging/danube-java/tree/main/examples).

### Start the Danube server

Use the [instructions from the documentation](https://danube-docs.dev-state.com/) to run the Danube broker/cluster.

### Create Producer

```java
import com.danubemessaging.client.DanubeClient;
import com.danubemessaging.client.Producer;
import java.util.Map;

DanubeClient client = DanubeClient.builder()
        .serviceUrl("http://127.0.0.1:6650")
        .build();

String topic = "/default/test_topic";
String producerName = "test_producer";

Producer producer = client.newProducer()
        .withTopic(topic)
        .withName(producerName)
        .build();

producer.create();
System.out.printf("The Producer %s was created%n", producerName);

byte[] payload = "Hello Danube".getBytes();
long messageId = producer.send(payload, Map.of());
System.out.printf("The Message with id %d was sent%n", messageId);

client.close();
```

### Reliable Dispatch (optional)

Reliable dispatch can be enabled when creating the producer; the broker will stream messages to consumers from WAL and cloud storage.

```java
import com.danubemessaging.client.DispatchStrategy;

Producer producer = client.newProducer()
        .withTopic(topic)
        .withName(producerName)
        .withReliableDispatch()
        .build();
```

### Key-Shared Routing

Tag messages with a routing key so all messages with the same key go to the same consumer:

```java
producer.sendWithKey(payload, Map.of(), "order-123");
```

### Create Consumer

```java
import com.danubemessaging.client.Consumer;
import com.danubemessaging.client.DanubeClient;
import com.danubemessaging.client.SubType;
import com.danubemessaging.client.model.StreamMessage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Flow;

DanubeClient client = DanubeClient.builder()
        .serviceUrl("http://127.0.0.1:6650")
        .build();

String topic = "/default/test_topic";
String consumerName = "test_consumer";
String subscriptionName = "test_subscription";

Consumer consumer = client.newConsumer()
        .withTopic(topic)
        .withConsumerName(consumerName)
        .withSubscription(subscriptionName)
        .withSubscriptionType(SubType.EXCLUSIVE)
        .build();

// Subscribe to the topic
consumer.subscribe();
System.out.printf("The Consumer %s was created%n", consumerName);

CountDownLatch shutdown = new CountDownLatch(1);

// Start receiving messages via Flow.Publisher
consumer.receive().subscribe(new Flow.Subscriber<>() {
    @Override
    public void onSubscribe(Flow.Subscription s) {
        s.request(Long.MAX_VALUE);
    }

    @Override
    public void onNext(StreamMessage msg) {
        System.out.printf("Received message: %s%n", new String(msg.payload()));

        // Acknowledge the message
        consumer.ack(msg);
    }

    @Override public void onError(Throwable t) { shutdown.countDown(); }
    @Override public void onComplete() { shutdown.countDown(); }
});

shutdown.await();
client.close();
```

### Key-Shared with Filtering

Subscribe to only specific routing keys in a Key-Shared subscription:

```java
Consumer consumer = client.newConsumer()
        .withTopic(topic)
        .withConsumerName("payments-worker")
        .withSubscription("orders-sub")
        .withSubscriptionType(SubType.KEY_SHARED)
        .withKeyFilter("payment")
        .withKeyFilter("invoice")
        .build();
```

### Schema Registry

```java
import com.danubemessaging.client.DanubeClient;
import com.danubemessaging.client.Producer;
import com.danubemessaging.client.SchemaRegistryClient;
import com.danubemessaging.client.schema.SchemaInfo;
import com.danubemessaging.client.schema.SchemaType;
import java.util.Map;

DanubeClient client = DanubeClient.builder()
        .serviceUrl("http://127.0.0.1:6650")
        .build();

SchemaRegistryClient schemaClient = client.newSchemaRegistry();

String jsonSchema = """
        {
          "type": "object",
          "properties": {
            "field1": {"type": "string"},
            "field2": {"type": "integer"}
          }
        }""";

// Register a JSON schema
schemaClient.registerSchema(
        schemaClient.newRegistration()
                .withSubject("my-app-events")
                .withSchemaType(SchemaType.JSON_SCHEMA)
                .withSchemaDefinition(jsonSchema.getBytes()));

// Create producer with schema reference
Producer producer = client.newProducer()
        .withTopic("/default/test_topic")
        .withName("schema_producer")
        .withSchemaLatest("my-app-events")
        .build();

producer.create();

// Any version of a subject, soft-deleted ones included
SchemaInfo v1 = schemaClient.getSubjectVersion("my-app-events", 1);

// Soft delete: hidden from listings and "latest", old messages stay decodable
schemaClient.deleteSchemaVersion("my-app-events", 1);
```

Schema types are `json_schema`, `avro`, `string`, `number` and `bytes`; only JSON Schema and Avro take a schema definition. Avro payloads are raw Avro datums: the message carries the schema id and version. A schema error (unknown subject or version) fails `create()` before the producer is registered.

Browse the [examples directory](https://github.com/danube-messaging/danube-java/tree/main/examples) for complete working code:

- **[SimpleProducerConsumer](examples/SimpleProducerConsumer.java)** — basic send/receive
- **[ReliableDispatch](examples/ReliableDispatchProducer.java)** — at-least-once delivery with acks
- **[Partitions](examples/PartitionsProducer.java)** — partitioned topic
- **[KeyShared](examples/KeySharedProducer.java)** — Key-Shared routing, filtering, and producer with routing keys
- **[JsonProducer](examples/JsonProducer.java)** / **[SchemaEvolution](examples/SchemaEvolution.java)** — schema registry integration
- **[RequestReplyExample](examples/RequestReplyExample.java)** — request-reply correlation workflow

## Contribution

Working on improving and adding new features. Please feel free to contribute or report any issues you encounter.

### Running Integration Tests

Before submitting a PR, start the test cluster and run the integration tests:

```bash
# 1. Start the cluster
cd docker/
docker compose up -d

# 2. Wait for the broker to be healthy
docker compose ps

# 3. Run the integration tests from the repository root
cd ..
mvn -pl danube-client -am verify -P integration-tests

# 4. Stop the cluster when done
cd docker/
docker compose down -v
```

### Repository layout

- `danube-client-proto` — generated protobuf + gRPC Java stubs
- `danube-client` — handwritten Java client API and internals

### Regenerating gRPC stubs

Make sure the proto files are the latest from the [Danube project](https://github.com/danube-messaging/danube/tree/main/danube-core/proto).

Copy all `.proto` files into:

```
danube-client-proto/src/main/proto/
  DanubeApi.proto
  SchemaRegistry.proto
```

No manual `protoc` install is required — Maven downloads the compiler and plugin automatically. Regenerate from the repo root:

```bash
mvn -pl danube-client-proto -am generate-sources
```

Or via the helper script:

```bash
bash scripts/generate-stubs.sh
```

Generated sources will be in:

- `danube-client-proto/target/generated-sources/protobuf/java`
- `danube-client-proto/target/generated-sources/protobuf/grpc-java`

### Build all modules

```bash
mvn clean verify
```
