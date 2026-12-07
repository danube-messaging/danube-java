package com.danubemessaging.client;

import com.danubemessaging.client.errors.DanubeClientException;
import com.danubemessaging.client.internal.auth.AuthService;
import com.danubemessaging.client.internal.connection.ConnectionManager;
import com.danubemessaging.client.internal.health.HealthCheckService;
import com.danubemessaging.client.internal.lookup.LookupService;
import com.danubemessaging.client.internal.retry.RetryManager;
import com.danubemessaging.client.model.BrokerAddress;
import com.danubemessaging.client.model.LookupResult;
import com.danubemessaging.client.model.StreamMessage;
import io.grpc.Channel;
import java.net.URI;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Flow;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Main entry point for interacting with Danube.
 */
public final class DanubeClient implements AutoCloseable {
    private final URI serviceUri;
    private final ConnectionManager connectionManager;
    private final AuthService authService;
    private final LookupService lookupService;
    private final RetryManager retryManager;
    private final HealthCheckService healthCheckService;
    private final ExecutorService ioExecutor;

    DanubeClient(
            URI serviceUri,
            ConnectionManager connectionManager,
            AuthService authService,
            LookupService lookupService,
            RetryManager retryManager,
            HealthCheckService healthCheckService,
            ExecutorService ioExecutor) {
        this.serviceUri = Objects.requireNonNull(serviceUri, "serviceUri");
        this.connectionManager = Objects.requireNonNull(connectionManager, "connectionManager");
        this.authService = Objects.requireNonNull(authService, "authService");
        this.lookupService = Objects.requireNonNull(lookupService, "lookupService");
        this.retryManager = Objects.requireNonNull(retryManager, "retryManager");
        this.healthCheckService = Objects.requireNonNull(healthCheckService, "healthCheckService");
        this.ioExecutor = Objects.requireNonNull(ioExecutor, "ioExecutor");
    }

    /** Returns a new builder for constructing a {@link DanubeClient}. */
    public static DanubeClientBuilder builder() {
        return new DanubeClientBuilder();
    }

    /** Returns the broker service URI this client is connected to. */
    public URI serviceUri() {
        return serviceUri;
    }

    /** Returns a new {@link ProducerBuilder} for creating a producer on this client. */
    public ProducerBuilder newProducer() {
        return new ProducerBuilder(this);
    }

    /** Returns a new {@link ConsumerBuilder} for creating a consumer on this client. */
    public ConsumerBuilder newConsumer() {
        return new ConsumerBuilder(this);
    }

    /** Returns a {@link SchemaRegistryClient} connected to this broker's schema registry. */
    public SchemaRegistryClient newSchemaRegistry() {
        return new SchemaRegistryClient(serviceUri, connectionManager, authService, ioExecutor);
    }

    /**
     * Resolves the broker address for a topic asynchronously.
     *
     * @param topic fully-qualified topic name, e.g. {@code /default/my-topic}
     * @return a future that resolves to the broker {@link LookupResult}
     */
    public CompletableFuture<LookupResult> lookupTopicAsync(String topic) {
        return CompletableFuture.supplyAsync(() -> lookupService.lookupTopic(serviceUri, topic), ioExecutor);
    }

    /**
     * Returns the partition topic names for a partitioned topic asynchronously.
     * Returns an empty list for non-partitioned topics.
     *
     * @param topic fully-qualified topic name
     * @return a future that resolves to the list of partition topic names
     */
    public CompletableFuture<List<String>> topicPartitionsAsync(String topic) {
        return CompletableFuture.supplyAsync(
                () -> lookupService.topicPartitions(serviceUri, topic),
                ioExecutor);
    }

    /**
     * Resolves which broker owns a topic in the cluster, following redirects.
     *
     * @param topic fully-qualified topic name
     * @return the owning broker address and proxy routing flag
     */
    public BrokerAddress resolveTopicBroker(String topic) {
        var resolved = lookupService.handleLookup(serviceUri, topic);
        return new BrokerAddress(resolved.connectUrl(), resolved.brokerUrl(), resolved.proxy());
    }

    /**
     * Asynchronously resolves which broker owns a topic in the cluster.
     *
     * @param topic fully-qualified topic name
     * @return a future resolving to {@link BrokerAddress}
     */
    public CompletableFuture<BrokerAddress> resolveTopicBrokerAsync(String topic) {
        return CompletableFuture.supplyAsync(() -> resolveTopicBroker(topic), ioExecutor);
    }

    /**
     * Returns a pooled gRPC {@link Channel} to a specific broker resolved via
     * {@link #resolveTopicBroker(String)}, configured with this client's TLS/mTLS settings.
     *
     * @param broker target broker address
     * @return pooled gRPC channel
     */
    public Channel getBrokerChannel(BrokerAddress broker) {
        Objects.requireNonNull(broker, "broker");
        return connectionManager.getConnection(broker.brokerUrl(), broker.connectUrl()).grpcChannel();
    }

    /**
     * Returns a pooled gRPC {@link Channel} directly to the configured {@code serviceUrl}.
     *
     * @return pooled gRPC channel
     */
    public Channel getServiceChannel() {
        return connectionManager.getConnection(serviceUri, serviceUri).grpcChannel();
    }

    /**
     * Asynchronously publishes a request to {@code requestTopic} and waits on a standard
     * {@code Non-Reliable} {@code replyTopic} for a response carrying a matching
     * {@link StreamMessage#ATTR_CORRELATION_ID}.
     */
    public CompletableFuture<StreamMessage> requestReplyAsync(
            String requestTopic,
            String replyTopic,
            byte[] payload,
            Map<String, String> attributes,
            Duration timeout) {
        byte[] payloadCopy = payload == null ? new byte[0] : payload.clone();
        Map<String, String> attrCopy = attributes == null ? null : Map.copyOf(attributes);
        return CompletableFuture.supplyAsync(
                () -> requestReply(requestTopic, replyTopic, payloadCopy, attrCopy, timeout),
                ioExecutor);
    }

    /**
     * Publishes a request to {@code requestTopic} and waits on a standard {@code Non-Reliable}
     * {@code replyTopic} for a response carrying a matching {@link StreamMessage#ATTR_CORRELATION_ID}.
     *
     * @param requestTopic destination topic for the request
     * @param replyTopic   topic where replies are published (auto-created as non-reliable if missing)
     * @param payload      request payload bytes (may be empty or null)
     * @param attributes   optional user attributes; may be null
     * @param timeout      maximum wait duration for a matching reply; must be positive
     * @return the matching reply {@link StreamMessage}
     */
    public StreamMessage requestReply(
            String requestTopic,
            String replyTopic,
            byte[] payload,
            Map<String, String> attributes,
            Duration timeout) {
        if (requestTopic == null || requestTopic.isBlank()) {
            throw new DanubeClientException("requestTopic is required");
        }
        if (replyTopic == null || replyTopic.isBlank()) {
            throw new DanubeClientException("replyTopic is required");
        }
        if (timeout == null || timeout.isZero() || timeout.isNegative()) {
            throw new DanubeClientException("timeout must be positive");
        }

        String correlationId = String.format("req-%016x", ThreadLocalRandom.current().nextLong());
        Map<String, String> attrs = buildRequestReplyAttributes(attributes, correlationId, replyTopic);

        boolean replyTopicMissing;
        try {
            replyTopicMissing = lookupService.topicPartitions(serviceUri, replyTopic).isEmpty();
        } catch (RuntimeException ignored) {
            replyTopicMissing = true;
        }

        if (replyTopicMissing) {
            try (Producer replyInit = newProducer()
                    .withTopic(replyTopic)
                    .withName("rr-reply-init-" + correlationId)
                    .build()) {
                replyInit.create();
            }
        }

        Consumer replyConsumer = newConsumer()
                .withTopic(replyTopic)
                .withConsumerName("rr-consumer-" + correlationId)
                .withSubscription("rr-sub-" + correlationId)
                .withSubscriptionType(SubType.EXCLUSIVE)
                .build();

        try {
            CompletableFuture<StreamMessage> replyFuture = new CompletableFuture<>();
            replyConsumer.receive().subscribe(new Flow.Subscriber<>() {
                private Flow.Subscription subscription;

                @Override
                public void onSubscribe(Flow.Subscription subscription) {
                    this.subscription = subscription;
                    subscription.request(Long.MAX_VALUE);
                }

                @Override
                public void onNext(StreamMessage item) {
                    if (matchesCorrelationId(item, correlationId)) {
                        if (replyFuture.complete(item) && subscription != null) {
                            subscription.cancel();
                        }
                    }
                }

                @Override
                public void onError(Throwable throwable) {
                    replyFuture.completeExceptionally(throwable);
                }

                @Override
                public void onComplete() {
                    if (!replyFuture.isDone()) {
                        replyFuture.completeExceptionally(new DanubeClientException(
                                "requestReply: reply stream closed before matching response arrived"));
                    }
                }
            });

            replyConsumer.subscribe();

            try (Producer requestProducer = newProducer()
                    .withTopic(requestTopic)
                    .withName("rr-producer-" + correlationId)
                    .build()) {
                requestProducer.create();
                requestProducer.send(payload == null ? new byte[0] : payload, attrs);
            }

            try {
                return replyFuture.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
            } catch (TimeoutException e) {
                throw new DanubeClientException(
                        "requestReply timed out after " + timeout + " waiting for correlationId " + correlationId,
                        e);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new DanubeClientException("Interrupted while waiting for requestReply response", e);
            } catch (ExecutionException e) {
                if (e.getCause() instanceof DanubeClientException dce) {
                    throw dce;
                }
                throw new DanubeClientException("requestReply failed", e.getCause());
            }
        } finally {
            replyConsumer.close();
        }
    }

    static Map<String, String> buildRequestReplyAttributes(
            Map<String, String> attributes,
            String correlationId,
            String replyTopic) {
        Map<String, String> merged = attributes == null ? new HashMap<>() : new HashMap<>(attributes);
        merged.put(StreamMessage.ATTR_CORRELATION_ID, correlationId);
        merged.put(StreamMessage.ATTR_REPLY_TO, replyTopic);
        return merged;
    }

    static boolean matchesCorrelationId(StreamMessage message, String expected) {
        return message != null && message.correlationId().map(expected::equals).orElse(false);
    }

    ConnectionManager connectionManager() {
        return connectionManager;
    }

    AuthService authService() {
        return authService;
    }

    LookupService lookupService() {
        return lookupService;
    }

    RetryManager retryManager() {
        return retryManager;
    }

    HealthCheckService healthCheckService() {
        return healthCheckService;
    }

    ExecutorService ioExecutor() {
        return ioExecutor;
    }

    @Override
    public void close() {
        ioExecutor.shutdown();
        connectionManager.close();
    }
}
