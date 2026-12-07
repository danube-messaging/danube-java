package com.danubemessaging.client.internal.consumer;

import com.danubemessaging.client.ConsumerOptions;
import com.danubemessaging.client.errors.DanubeClientException;
import com.danubemessaging.client.internal.auth.AuthService;
import com.danubemessaging.client.internal.connection.BrokerAddress;
import com.danubemessaging.client.internal.connection.ConnectionManager;
import com.danubemessaging.client.internal.health.HealthCheckService;
import com.danubemessaging.client.internal.lookup.LookupService;
import com.danubemessaging.client.internal.retry.RetryManager;
import com.danubemessaging.client.model.CancelTaskTreeResult;
import com.danubemessaging.client.model.ExtendVisibilityResult;
import com.danubemessaging.client.model.ReportProgressResult;
import com.danubemessaging.client.model.StreamMessage;
import com.google.protobuf.ByteString;
import danube.ConsumerServiceGrpc;
import danube.DanubeApi;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.stub.MetadataUtils;
import java.net.URI;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Consumer bound to one concrete topic (or partition topic).
 */
public final class TopicConsumer {
    private static final Logger LOG = LoggerFactory.getLogger(TopicConsumer.class);
    private static final long CLOSE_RPC_TIMEOUT_MS = 2_000L;
    private enum LifecycleState {
        NEW,
        SUBSCRIBED,
        CLOSED
    }

    private final URI serviceUri;
    private final ConnectionManager connectionManager;
    private final LookupService lookupService;
    private final AuthService authService;
    private final HealthCheckService healthCheckService;
    private final RetryManager retryManager;
    private final ConsumerOptions options;
    private final String topic;
    private final String consumerName;
    private final AtomicLong requestId = new AtomicLong();
    private final AtomicReference<LifecycleState> lifecycleState = new AtomicReference<>(LifecycleState.NEW);

    private volatile BrokerAddress brokerAddress;
    private volatile long consumerId;
    private final AtomicBoolean stopSignal = new AtomicBoolean(false);
    private volatile Thread healthCheckThread;

    public TopicConsumer(
            URI serviceUri,
            ConnectionManager connectionManager,
            LookupService lookupService,
            AuthService authService,
            HealthCheckService healthCheckService,
            RetryManager retryManager,
            ConsumerOptions options,
            String topic,
            String consumerName) {
        this.serviceUri = serviceUri;
        this.connectionManager = connectionManager;
        this.lookupService = lookupService;
        this.authService = authService;
        this.healthCheckService = healthCheckService;
        this.retryManager = retryManager;
        this.options = options;
        this.topic = topic;
        this.consumerName = consumerName;
    }

    public synchronized long subscribe() {
        ensureOpen();

        if (lifecycleState.get() == LifecycleState.SUBSCRIBED && consumerId != 0) {
            return consumerId;
        }

        brokerAddress = lookupService.tryLookup(serviceUri, topic);
        int attempts = 0;

        while (true) {
            try {
                return trySubscribe();
            } catch (RuntimeException error) {
                if (!retryManager.isRetryable(error)) {
                    throw error;
                }
                attempts++;
                if (attempts > retryManager.maxRetries()) {
                    throw error;
                }
                brokerAddress = lookupService.tryLookup(serviceUri, topic);
                sleepBackoff(retryManager.calculateBackoff(attempts - 1));
            }
        }
    }

    private long trySubscribe() {
        var connection = connectionManager.getConnection(brokerAddress.brokerUrl(), brokerAddress.connectUrl());

        var stub = ConsumerServiceGrpc.newBlockingStub(connection.grpcChannel())
                .withInterceptors(MetadataUtils.newAttachHeadersInterceptor(metadata()));

        DanubeApi.ConsumerRequest request = DanubeApi.ConsumerRequest.newBuilder()
                .setRequestId(requestId.incrementAndGet())
                .setTopicName(topic)
                .setConsumerName(consumerName)
                .setSubscription(options.subscription())
                .setSubscriptionType(options.subType().toProto())
                .addAllKeyFilters(options.keyFilters())
                .setInitialPosition(options.initialPosition().toProto())
                .build();

        try {
            DanubeApi.ConsumerResponse response = stub.subscribe(request);
            consumerId = response.getConsumerId();
            startBackgroundHealthCheck();
            lifecycleState.set(LifecycleState.SUBSCRIBED);
            notifySubscribed(consumerId);
            return consumerId;
        } catch (Exception e) {
            notifyError(e, false);
            throw new DanubeClientException("Failed to subscribe consumer for topic: " + topic, e);
        }
    }

    public void receiveLoop(Consumer<StreamMessage> messageConsumer, java.util.function.BooleanSupplier isRunning) {
        int attempts = 0;

        while (isRunning.getAsBoolean() && lifecycleState.get() != LifecycleState.CLOSED) {
            if (consumerId == 0) {
                subscribe();
            }

            if (stopSignal.compareAndSet(true, false)) {
                relookupAndResubscribe();
                continue;
            }

            var connection = connectionManager.getConnection(brokerAddress.brokerUrl(), brokerAddress.connectUrl());
            var stub = ConsumerServiceGrpc.newBlockingStub(connection.grpcChannel())
                    .withInterceptors(MetadataUtils.newAttachHeadersInterceptor(metadata()));
            DanubeApi.ReceiveRequest request = DanubeApi.ReceiveRequest.newBuilder()
                    .setRequestId(requestId.incrementAndGet())
                    .setConsumerId(consumerId)
                    .build();

            try {
                var iterator = stub.receiveMessages(request);
                while (isRunning.getAsBoolean() && lifecycleState.get() != LifecycleState.CLOSED
                        && iterator.hasNext()) {
                    messageConsumer.accept(StreamMessage.fromProto(iterator.next()));
                }
                attempts = 0;
            } catch (RuntimeException error) {
                if (!isRunning.getAsBoolean() || lifecycleState.get() == LifecycleState.CLOSED) {
                    return;
                }

                if (retryManager.isUnrecoverable(error)) {
                    notifyError(error, true);
                    relookupAndResubscribe();
                    attempts = 0;
                    continue;
                }

                if (!retryManager.isRetryable(error)) {
                    notifyError(error, false);
                    throw error;
                }

                notifyError(error, true);

                attempts++;
                if (attempts > retryManager.maxRetries()) {
                    relookupAndResubscribe();
                    attempts = 0;
                    continue;
                }

                sleepBackoff(retryManager.calculateBackoff(attempts - 1));
            }
        }
    }

    public void ack(StreamMessage message) {
        executeConsumerRpc("ack message", stub -> {
            DanubeApi.AckRequest request = DanubeApi.AckRequest.newBuilder()
                    .setRequestId(requestId.incrementAndGet())
                    .setMsgId(message.messageId().toProto())
                    .setSubscriptionName(options.subscription())
                    .build();
            stub.ack(request);
            return null;
        });
    }

    public void nack(StreamMessage message, Long delayMs, String reason) {
        executeConsumerRpc("nack message", stub -> {
            var builder = DanubeApi.NackRequest.newBuilder()
                    .setRequestId(requestId.incrementAndGet())
                    .setMsgId(message.messageId().toProto())
                    .setSubscriptionName(options.subscription());
            if (delayMs != null) {
                builder.setDelayMs(delayMs);
            }
            if (reason != null) {
                builder.setReason(reason);
            }
            stub.nack(builder.build());
            return null;
        });
    }

    public ExtendVisibilityResult extendVisibility(StreamMessage message, long extensionMs) {
        return executeConsumerRpc("extend visibility", stub -> {
            DanubeApi.ExtendVisibilityRequest request = DanubeApi.ExtendVisibilityRequest.newBuilder()
                    .setRequestId(requestId.incrementAndGet())
                    .setMsgId(message.messageId().toProto())
                    .setSubscriptionName(options.subscription())
                    .setExtensionMs(extensionMs)
                    .build();
            DanubeApi.ExtendVisibilityResponse response = stub.extendVisibility(request);
            return new ExtendVisibilityResult(
                    response.getRequestId(),
                    response.getSuccess(),
                    response.getNewDeadlineMs());
        });
    }

    public ReportProgressResult reportProgress(StreamMessage message, byte[] checkpoint, long extensionMs) {
        ByteString checkpointBytes = ByteString.copyFrom(checkpoint == null ? new byte[0] : checkpoint);
        return executeConsumerRpc("report progress", stub -> {
            DanubeApi.ReportProgressRequest request = DanubeApi.ReportProgressRequest.newBuilder()
                    .setRequestId(requestId.incrementAndGet())
                    .setMsgId(message.messageId().toProto())
                    .setSubscriptionName(options.subscription())
                    .setCheckpoint(checkpointBytes)
                    .setExtensionMs(extensionMs)
                    .build();
            DanubeApi.ReportProgressResponse response = stub.reportProgress(request);
            return new ReportProgressResult(response.getRequestId(), response.getAccepted());
        });
    }

    public CancelTaskTreeResult cancelTaskTree(String targetTopic, String rootMsgId, String reason) {
        return executeConsumerRpc("cancel task tree", stub -> {
            DanubeApi.CancelTaskTreeRequest request = DanubeApi.CancelTaskTreeRequest.newBuilder()
                    .setRequestId(requestId.incrementAndGet())
                    .setTopicName(targetTopic)
                    .setRootMsgId(rootMsgId)
                    .setReason(reason == null ? "" : reason)
                    .build();
            DanubeApi.CancelTaskTreeResponse response = stub.cancelTaskTree(request);
            return new CancelTaskTreeResult(
                    response.getRequestId(),
                    response.getCancelled(),
                    response.getEvictedInFlight());
        });
    }

    private <T> T executeConsumerRpc(
            String action,
            Function<ConsumerServiceGrpc.ConsumerServiceBlockingStub, T> rpcCall) {
        int attempts = 0;
        boolean recovered = false;
        while (true) {
            ensureOpen();

            if (consumerId == 0) {
                throw new DanubeClientException("Consumer is not subscribed for topic: " + topic);
            }

            var connection = connectionManager.getConnection(brokerAddress.brokerUrl(), brokerAddress.connectUrl());
            var stub = ConsumerServiceGrpc.newBlockingStub(connection.grpcChannel())
                    .withInterceptors(MetadataUtils.newAttachHeadersInterceptor(metadata()));

            try {
                return rpcCall.apply(stub);
            } catch (RuntimeException error) {
                if (retryManager.isUnrecoverable(error)) {
                    if (recovered) {
                        notifyError(error, false);
                        throw new DanubeClientException("Failed to " + action + " for topic: " + topic, error);
                    }
                    recovered = true;
                    notifyError(error, true);
                    relookupAndResubscribe();
                    attempts = 0;
                    continue;
                }

                if (!retryManager.isRetryable(error)) {
                    notifyError(error, false);
                    throw new DanubeClientException("Failed to " + action + " for topic: " + topic, error);
                }

                notifyError(error, true);

                attempts++;
                if (attempts > retryManager.maxRetries()) {
                    if (recovered) {
                        throw new DanubeClientException("Failed to " + action + " for topic: " + topic, error);
                    }
                    recovered = true;
                    relookupAndResubscribe();
                    attempts = 0;
                    continue;
                }

                sleepBackoff(retryManager.calculateBackoff(attempts - 1));
            }
        }
    }

    public synchronized void relookupAndResubscribe() {
        ensureOpen();
        cancelHealthCheckTask();
        consumerId = 0;
        subscribe();
    }

    public synchronized void close() {
        if (lifecycleState.get() == LifecycleState.CLOSED) {
            return;
        }

        long id = consumerId;
        BrokerAddress addr = brokerAddress;

        cancelHealthCheckTask();
        lifecycleState.set(LifecycleState.CLOSED);
        consumerId = 0;

        if (id != 0 && addr != null) {
            closeOnBroker(addr, id);
        }

        notifyClosed();
    }

    private void closeOnBroker(BrokerAddress addr, long id) {
        try {
            Metadata md = new Metadata();
            authService.insertTokenIfNeeded(md, serviceUri);
            RetryManager.insertProxyHeader(md, addr.brokerUrl().toString(), addr.proxy());

            var connection = connectionManager.getConnection(addr.brokerUrl(), addr.connectUrl());
            var stub = ConsumerServiceGrpc.newBlockingStub(connection.grpcChannel())
                    .withInterceptors(MetadataUtils.newAttachHeadersInterceptor(md))
                    .withDeadlineAfter(CLOSE_RPC_TIMEOUT_MS, TimeUnit.MILLISECONDS);

            DanubeApi.CloseConsumerRequest request = DanubeApi.CloseConsumerRequest.newBuilder()
                    .setRequestId(requestId.incrementAndGet())
                    .setConsumerId(id)
                    .build();

            stub.closeConsumer(request);
        } catch (RuntimeException error) {
            if (RetryManager.statusCode(error) != Status.Code.UNIMPLEMENTED) {
                LOG.debug("CloseConsumer failed for topic {} (consumerId={}): {}", topic, id, error.getMessage());
            }
        }
    }

    public String topic() {
        return topic;
    }

    public String consumerName() {
        return consumerName;
    }

    private void ensureOpen() {
        if (lifecycleState.get() == LifecycleState.CLOSED) {
            throw new DanubeClientException("Topic consumer is closed: " + topic);
        }
    }

    private void notifySubscribed(long id) {
        try {
            options.eventListener().onConsumerSubscribed(topic, consumerName, id);
        } catch (RuntimeException ignore) {
            // Listener errors must never break client flow.
        }
    }

    private void notifyClosed() {
        try {
            options.eventListener().onConsumerClosed(topic, consumerName);
        } catch (RuntimeException ignore) {
            // Listener errors must never break client flow.
        }
    }

    private void notifyError(Throwable error, boolean retryable) {
        try {
            options.eventListener().onConsumerError(topic, consumerName, error, retryable);
        } catch (RuntimeException ignore) {
            // Listener errors must never break client flow.
        }
    }

    private void startBackgroundHealthCheck() {
        cancelHealthCheckTask();
        stopSignal.set(false);
        healthCheckThread = healthCheckService.startBackgroundHealthCheck(
                serviceUri,
                brokerAddress,
                DanubeApi.HealthCheckRequest.ClientType.Consumer,
                consumerId,
                stopSignal);
    }

    private void cancelHealthCheckTask() {
        Thread t = healthCheckThread;
        if (t != null) {
            t.interrupt();
            healthCheckThread = null;
        }
    }

    private Metadata metadata() {
        Metadata metadata = new Metadata();
        authService.insertTokenIfNeeded(metadata, serviceUri);
        if (brokerAddress != null) {
            RetryManager.insertProxyHeader(metadata, brokerAddress.brokerUrl().toString(), brokerAddress.proxy());
        }
        return metadata;
    }

    private static void sleepBackoff(java.time.Duration backoff) {
        try {
            Thread.sleep(backoff);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new DanubeClientException("Interrupted while backing off for retry", interrupted);
        }
    }
}
