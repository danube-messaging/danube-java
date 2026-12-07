# AGENTS.md — `danube-java`

Guidance for coding agents maintaining the Java client SDK for Danube Messaging.

## Reference Source of Truth

- **Protocol & client behavior**: `../danube/danube-core/proto/` (`DanubeApi.proto`, `SchemaRegistry.proto`) and `../danube/danube-client/src/` (Rust reference client).
- When bringing `danube-java` up to date with `danube`:
  1. Copy `DanubeApi.proto` and `SchemaRegistry.proto` verbatim into `danube-client-proto/src/main/proto/`.
  2. Regenerate and compile stubs via `mvn -pl danube-client-proto -am generate-sources compile` (uses `protobuf-maven-plugin`; no system `protoc` binary needed).
  3. Inspect `../danube/danube-client/src/` for matching retry, health check, auth, lookup, producer, consumer, and schema registry semantics.

## Repository Layout

- `pom.xml` — multi-module Maven parent (`Java 21`, gRPC `1.71.0`, Protobuf `3.25.5`, JUnit Jupiter `5.11.4`).
- `danube-client-proto/` — generated Java protobuf + gRPC stubs (never hand-edit generated files in `target/`).
- `danube-client/` — handwritten client SDK (`com.danubemessaging.client.*`):
  - Public API: `DanubeClient`, `DanubeClientBuilder`, `Producer`, `ProducerBuilder`, `Consumer`, `ConsumerBuilder`, `SchemaRegistryClient`, `InitialPosition`, `SubType`, `DispatchStrategy`, `ProducerAccessMode`, options & listeners.
  - Models: `com.danubemessaging.client.model.*` (`StreamMessage`, `MessageId`, `BrokerAddress`, `LookupResult`, `ExtendVisibilityResult`, `ReportProgressResult`, `CancelTaskTreeResult`).
  - Schemas: `com.danubemessaging.client.schema.*` (`SubjectSummary`, `SchemaInfo`, `SchemaRegistration`, etc.).
  - Internals: `com.danubemessaging.client.internal.*` (`auth`, `connection`, `consumer`, `health`, `lookup`, `producer`, `retry`).
- `examples/` — standalone `.java` examples compiled against the packaged JARs + runtime dependencies.
- `docker/` — single-node Danube v0.19+ broker (`ghcr.io/danube-messaging/danube:latest` with `up cluster --single-node`, no YAML config).
- `.github/workflows/integration-tests.yml` — CI workflow spinning up `docker/docker-compose.yml` and running Surefire + Failsafe tests.

## Architecture & Conventions

- **Java 21 + Virtual Threads**: `DanubeClient` uses `Executors.newVirtualThreadPerTaskExecutor()` for async (`*Async`) operations and per-partition receive loops; `HealthCheckService` runs on virtual threads with a 5s interval and 5s RPC deadline.
- **Reactive `Flow.Publisher`**: `Consumer.receive()` returns a `SubmissionPublisher<StreamMessage>`. Callers should subscribe their `Flow.Subscriber` **before** `consumer.subscribe()` (or before triggering immediate messages) to avoid missing early deliveries.
- **Backwards compatibility**: Keep overloaded constructors/methods on public records/builders (`StreamMessage` 10-arg constructor, `ConsumerOptions` 9-arg constructor, `ConnectionOptions` 6-arg constructor, `ProducerBuilder.withDispatchStrategy`) so existing callers compile unchanged.
- **Public vs internal types**: Never expose `com.danubemessaging.client.internal.*` types (such as internal `BrokerAddress`) in public method signatures; use `com.danubemessaging.client.model.BrokerAddress` and `io.grpc.Channel` (so callers cannot shut down pooled `ManagedChannel`s).
- **Routing key hash parity**: `Producer.partitionIndexForKey` must match Rust/Go unsigned 64-bit FNV-1a modulo (`Long.remainderUnsigned(fnv1aHash(key), partitionCount)`), never signed `int` truncation.
- **Graceful close**: `Consumer.close()` -> `TopicConsumer.close()` must call `CloseConsumer` (2s deadline), silently ignoring `Status.Code.UNIMPLEMENTED` for older brokers, and `Producer` / `Consumer` / `DanubeClient` implement `AutoCloseable`.
- **Retry backoff**: `RetryManager.calculateBackoff(attempt)` uses exponential backoff (`base * 2^min(attempt, 16)`) capped at `maxBackoffMs` with 50–100% jitter; bounded recovery (`recovered` flag) prevents infinite retry loops on permanent `UNRECOVERABLE` errors.

## Test Naming & Commands

- **Unit tests** (`*Test.java`, Maven Surefire, no broker required):
  ```bash
  mvn clean test
  ```
- **Integration tests** (`*IT.java`, Maven Failsafe, requires running broker on `127.0.0.1:6650` or `DANUBE_BROKER_URL`):
  ```bash
  cd docker && docker compose up -d && cd ..
  mvn -pl danube-client -am verify -P integration-tests
  cd docker && docker compose down -v
  ```
- **Compile all examples** (ensure no stale imports or signature mismatches):
  ```bash
  mvn -DskipTests package
  mvn -pl danube-client dependency:copy-dependencies -DoutputDirectory=target/dependency -DincludeScope=runtime -q
  CP=$(find danube-client/target/dependency -name "*.jar" | tr '\n' ':')$(find danube-client/target danube-client-proto/target -maxdepth 1 -name "*.jar" ! -name "*-sources.jar" ! -name "*-javadoc.jar" | tr '\n' ':')
  javac -cp "$CP" -d /tmp/danube-examples-out examples/*.java
  ```
  Remember to clean up `/tmp/danube-examples-out` and tear down Docker containers (`docker compose down -v`) after testing.

## Release Process (Maven Central)

Publishing uses the `release` Maven profile in `pom.xml` (sources jar, javadoc jar, GPG signing, and Sonatype Central Portal upload via `central-publishing-maven-plugin`).

### 1. Bump version across all files
Update the release version (no `-SNAPSHOT` suffix) together in:
- `pom.xml` (`<version>`)
- `danube-client-proto/pom.xml` (`<parent><version>`)
- `danube-client/pom.xml` (`<parent><version>`)
- `README.md` (Maven `<version>` and Gradle `implementation` snippets)

Or update the POMs with Maven and then update `README.md`:
```bash
mvn versions:set -DnewVersion=X.Y.Z -DgenerateBackupPoms=false
```

### 2. Pre-release verification
1. Run unit tests (`mvn clean test`).
2. Run integration tests against the local Docker broker (`cd docker && docker compose up -d && cd .. && mvn -pl danube-client -am verify -P integration-tests && cd docker && docker compose down -v`).
3. Dry-run packaging and GPG signing locally (`GPG_TTY=$(tty) mvn -Prelease -DskipTests verify`).

### 3. Tag and deploy (maintainer local execution)
Requires `~/.m2/settings.xml` server `<id>central</id>` credentials and a published GPG signing key:
```bash
git commit -am "release: vX.Y.Z"
git tag vX.Y.Z
git push origin main --tags
export GPG_TTY=$(tty)
mvn -Prelease -DskipTests deploy
```
(Optionally pass `-Dgpg.passphrase=...` if needed for non-interactive GPG signing.)

### Agent Guardrail
- Agents **may** prepare version bumps, update `README.md`, and run `mvn clean test` / integration checks.
- Agents must **never** run `mvn deploy`, inspect or modify `~/.m2/settings.xml` or GPG keys, or create/push release tags unless explicitly asked by the user.

