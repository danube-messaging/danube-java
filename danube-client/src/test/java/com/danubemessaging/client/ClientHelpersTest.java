package com.danubemessaging.client;

import com.danubemessaging.client.internal.auth.AuthService;
import com.danubemessaging.client.internal.connection.ConnectionOptions;
import com.danubemessaging.client.model.MessageId;
import com.danubemessaging.client.model.StreamMessage;
import danube.DanubeApi;
import io.grpc.Metadata;
import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class ClientHelpersTest {

    @Test
    void initialPositionProtoMappingAndOptionsCompatibility() {
        assertEquals(DanubeApi.ConsumerRequest.InitialPosition.Latest, InitialPosition.LATEST.toProto());
        assertEquals(DanubeApi.ConsumerRequest.InitialPosition.Earliest, InitialPosition.EARLIEST.toProto());

        ConsumerOptions legacy = new ConsumerOptions(
                "/default/t", "c", "sub", SubType.SHARED, List.of(), ConsumerEventListener.noop(), 0, 0, 0);
        assertEquals(InitialPosition.LATEST, legacy.initialPosition());

        ConsumerOptions withNullPos = new ConsumerOptions(
                "/default/t", "c", "sub", SubType.EXCLUSIVE, List.of(), ConsumerEventListener.noop(), 0, 0, 0, null);
        assertEquals(InitialPosition.LATEST, withNullPos.initialPosition());
    }

    @Test
    void authServiceAttachesTokenAndInternalBroker() {
        ConnectionOptions legacy = new ConnectionOptions(
                false, Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty());
        assertTrue(legacy.internalBroker().isEmpty());

        ConnectionOptions withInternal = new ConnectionOptions(
                true, Optional.empty(), Optional.empty(), Optional.empty(),
                Optional.of("jwt-abc"), Optional.empty(), Optional.of("broker-1"));
        AuthService authService = new AuthService(withInternal);

        Metadata md = new Metadata();
        authService.insertTokenIfNeeded(md, URI.create("https://127.0.0.1:6650"));

        assertEquals("Bearer jwt-abc",
                md.get(Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER)));
        assertEquals("broker-1",
                md.get(Metadata.Key.of("x-danube-internal-broker", Metadata.ASCII_STRING_MARSHALLER)));
    }

    @Test
    void requestReplyAttributesAndCorrelationMatching() {
        Map<String, String> attrs = DanubeClient.buildRequestReplyAttributes(
                Map.of("trace", "t-1"), "corr-123", "/default/replies");

        assertEquals("t-1", attrs.get("trace"));
        assertEquals("corr-123", attrs.get(StreamMessage.ATTR_CORRELATION_ID));
        assertEquals("/default/replies", attrs.get(StreamMessage.ATTR_REPLY_TO));

        StreamMessage reply = new StreamMessage(
                1L,
                new MessageId(1L, "/default/replies", "127.0.0.1:6650", 0L),
                new byte[0],
                0L,
                "worker",
                "rr-sub",
                attrs,
                null,
                null,
                null,
                1);
        assertTrue(DanubeClient.matchesCorrelationId(reply, "corr-123"));
        assertFalse(DanubeClient.matchesCorrelationId(reply, "corr-other"));
        assertFalse(DanubeClient.matchesCorrelationId(null, "corr-123"));
    }

    @Test
    void producerBuilderReliableDispatchConvenienceMethod() {
        DanubeClient client = DanubeClient.builder()
                .serviceUrl("http://127.0.0.1:6650")
                .withInternalBroker("broker-a")
                .build();
        try {
            Producer producer = client.newProducer()
                    .withTopic("/default/reliable_helper")
                    .withName("p-helper")
                    .withReliableDispatch()
                    .build();
            assertEquals(DispatchStrategy.RELIABLE, producer.options().dispatchStrategy());
        } finally {
            client.close();
        }
    }
}

