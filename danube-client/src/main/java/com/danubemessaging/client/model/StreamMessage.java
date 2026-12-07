package com.danubemessaging.client.model;

import danube.DanubeApi;
import java.util.Map;
import java.util.Optional;

/**
 * Message delivered by a consumer receive stream.
 */
public record StreamMessage(
        long requestId,
        MessageId messageId,
        byte[] payload,
        long publishTime,
        String producerName,
        String subscriptionName,
        Map<String, String> attributes,
        Long schemaId,
        Integer schemaVersion,
        String routingKey,
        int deliveryCount) {

    public static final String ATTR_CORRELATION_ID = "x-danube-correlation-id";
    public static final String ATTR_REPLY_TO = "x-danube-reply-to";
    public static final String ATTR_PARENT_MSG_ID = "x-danube-parent-msg-id";
    public static final String ATTR_ROOT_MSG_ID = "x-danube-root-msg-id";
    public static final String ATTR_DEADLINE_MS = "x-danube-deadline-ms";
    public static final String ATTR_COMPUTE_COST_UNITS = "x-danube-compute-cost-units";
    public static final String ATTR_CHECKPOINT_B64 = "x-danube-checkpoint-b64";

    public StreamMessage {
        payload = payload == null ? new byte[0] : payload.clone();
        attributes = attributes == null ? Map.of() : Map.copyOf(attributes);
    }

    public StreamMessage(
            long requestId,
            MessageId messageId,
            byte[] payload,
            long publishTime,
            String producerName,
            String subscriptionName,
            Map<String, String> attributes,
            Long schemaId,
            Integer schemaVersion,
            String routingKey) {
        this(requestId, messageId, payload, publishTime, producerName, subscriptionName,
                attributes, schemaId, schemaVersion, routingKey, 0);
    }

    @Override
    public byte[] payload() {
        return payload.clone();
    }

    public Optional<String> correlationId() {
        return Optional.ofNullable(attributes.get(ATTR_CORRELATION_ID));
    }

    public Optional<String> replyTo() {
        return Optional.ofNullable(attributes.get(ATTR_REPLY_TO));
    }

    public Optional<String> parentMsgId() {
        return Optional.ofNullable(attributes.get(ATTR_PARENT_MSG_ID));
    }

    public Optional<String> rootMsgId() {
        return Optional.ofNullable(attributes.get(ATTR_ROOT_MSG_ID));
    }

    public Optional<Long> deadlineMs() {
        return parseLongAttribute(ATTR_DEADLINE_MS);
    }

    public Optional<Long> computeCostUnits() {
        return parseLongAttribute(ATTR_COMPUTE_COST_UNITS);
    }

    public Optional<String> checkpointB64() {
        return Optional.ofNullable(attributes.get(ATTR_CHECKPOINT_B64));
    }

    private Optional<Long> parseLongAttribute(String key) {
        String raw = attributes.get(key);
        if (raw == null || raw.isBlank()) {
            return Optional.empty();
        }
        try {
            return Optional.of(Long.parseLong(raw));
        } catch (NumberFormatException ignored) {
            return Optional.empty();
        }
    }

    public static StreamMessage fromProto(DanubeApi.StreamMessage proto) {
        Long schemaId = proto.hasSchemaId() ? proto.getSchemaId() : null;
        Integer schemaVersion = proto.hasSchemaVersion() ? proto.getSchemaVersion() : null;
        String routingKey = proto.hasRoutingKey() ? proto.getRoutingKey() : null;

        return new StreamMessage(
                proto.getRequestId(),
                MessageId.fromProto(proto.getMsgId()),
                proto.getPayload().toByteArray(),
                proto.getPublishTime(),
                proto.getProducerName(),
                proto.getSubscriptionName(),
                proto.getAttributesMap(),
                schemaId,
                schemaVersion,
                routingKey,
                proto.getDeliveryCount());
    }
}
