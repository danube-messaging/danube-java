package com.danubemessaging.client;

import com.danubemessaging.client.model.MessageId;
import com.danubemessaging.client.model.StreamMessage;
import com.google.protobuf.ByteString;
import danube.DanubeApi;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class StreamMessageTest {

    @Test
    void backwardsCompatibleConstructorDefaultsDeliveryCountToZero() {
        MessageId msgId = new MessageId(1L, "/default/t", "127.0.0.1:6650", 42L);
        byte[] payload = "hello".getBytes(StandardCharsets.UTF_8);
        Map<String, String> attrs = new HashMap<>();
        attrs.put("k", "v");

        StreamMessage msg = new StreamMessage(
                10L, msgId, payload, 1234L, "prod", "sub", attrs, 5L, 2, "rk");

        assertEquals(0, msg.deliveryCount());
        // Verify defensive copies
        payload[0] = 'X';
        attrs.put("extra", "bad");
        assertEquals("hello", new String(msg.payload(), StandardCharsets.UTF_8));
        assertNull(msg.attributes().get("extra"));
    }

    @Test
    void fromProtoPopulatesDeliveryCountAndAttributes() {
        DanubeApi.StreamMessage proto = DanubeApi.StreamMessage.newBuilder()
                .setRequestId(77L)
                .setMsgId(DanubeApi.MsgID.newBuilder()
                        .setProducerId(3L)
                        .setTopicName("/default/agent")
                        .setBrokerAddr("127.0.0.1:6650")
                        .setTopicOffset(9L)
                        .build())
                .setPayload(ByteString.copyFromUtf8("task"))
                .setPublishTime(9999L)
                .setProducerName("planner")
                .setSubscriptionName("workers")
                .putAttributes(StreamMessage.ATTR_CORRELATION_ID, "corr-1")
                .putAttributes(StreamMessage.ATTR_REPLY_TO, "/default/replies")
                .putAttributes(StreamMessage.ATTR_PARENT_MSG_ID, "parent-9")
                .putAttributes(StreamMessage.ATTR_ROOT_MSG_ID, "root-0")
                .putAttributes(StreamMessage.ATTR_DEADLINE_MS, "1700000000000")
                .putAttributes(StreamMessage.ATTR_COMPUTE_COST_UNITS, "250")
                .putAttributes(StreamMessage.ATTR_CHECKPOINT_B64, "c3RlcDE=")
                .setSchemaId(11L)
                .setSchemaVersion(3)
                .setRoutingKey("rk-1")
                .setDeliveryCount(4)
                .build();

        StreamMessage msg = StreamMessage.fromProto(proto);
        assertEquals(4, msg.deliveryCount());
        assertEquals(11L, msg.schemaId());
        assertEquals(3, msg.schemaVersion());
        assertEquals("rk-1", msg.routingKey());
        assertEquals("corr-1", msg.correlationId().orElseThrow());
        assertEquals("/default/replies", msg.replyTo().orElseThrow());
        assertEquals("parent-9", msg.parentMsgId().orElseThrow());
        assertEquals("root-0", msg.rootMsgId().orElseThrow());
        assertEquals(1700000000000L, msg.deadlineMs().orElseThrow());
        assertEquals(250L, msg.computeCostUnits().orElseThrow());
        assertEquals("c3RlcDE=", msg.checkpointB64().orElseThrow());
    }

    @Test
    void attributeHelpersHandleMissingAndInvalidNumbers() {
        MessageId msgId = new MessageId(1L, "/default/t", "127.0.0.1:6650", 1L);
        StreamMessage msg = new StreamMessage(
                1L, msgId, new byte[0], 0L, "p", "s",
                Map.of(
                        StreamMessage.ATTR_DEADLINE_MS, "not-a-number",
                        StreamMessage.ATTR_COMPUTE_COST_UNITS, ""),
                null, null, null, 2);

        assertTrue(msg.correlationId().isEmpty());
        assertTrue(msg.replyTo().isEmpty());
        assertTrue(msg.parentMsgId().isEmpty());
        assertTrue(msg.rootMsgId().isEmpty());
        assertTrue(msg.deadlineMs().isEmpty());
        assertTrue(msg.computeCostUnits().isEmpty());
        assertTrue(msg.checkpointB64().isEmpty());
        assertEquals(2, msg.deliveryCount());
    }
}

