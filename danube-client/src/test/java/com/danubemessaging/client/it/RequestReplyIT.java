package com.danubemessaging.client.it;

import com.danubemessaging.client.Consumer;
import com.danubemessaging.client.DanubeClient;
import com.danubemessaging.client.Producer;
import com.danubemessaging.client.SubType;
import com.danubemessaging.client.errors.DanubeClientException;
import com.danubemessaging.client.model.StreamMessage;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.Flow;

import static com.danubemessaging.client.it.TestHelpers.newClient;
import static com.danubemessaging.client.it.TestHelpers.uniqueTopic;
import static org.junit.jupiter.api.Assertions.*;

class RequestReplyIT {

    @Test
    void requestReplyRoundTripAndTimeout() {
        String requestTopic = uniqueTopic("/default/rr_requests");
        String replyTopic = uniqueTopic("/default/rr_replies");

        try (DanubeClient client = newClient()) {
            try (Producer init = client.newProducer()
                    .withTopic(requestTopic)
                    .withName("rr-it-init")
                    .build()) {
                init.create();
            }

            try (Consumer responder = client.newConsumer()
                    .withTopic(requestTopic)
                    .withConsumerName("rr-it-worker")
                    .withSubscription("rr-it-sub")
                    .withSubscriptionType(SubType.SHARED)
                    .build()) {
                responder.receive().subscribe(new Flow.Subscriber<>() {
                    @Override
                    public void onSubscribe(Flow.Subscription subscription) {
                        subscription.request(Long.MAX_VALUE);
                    }

                    @Override
                    public void onNext(StreamMessage msg) {
                        String corrId = msg.correlationId().orElseThrow();
                        String targetReply = msg.replyTo().orElseThrow();
                        String body = new String(msg.payload(), StandardCharsets.UTF_8);
                        try (Producer replyProd = client.newProducer()
                                .withTopic(targetReply)
                                .withName("rr-it-reply-" + corrId)
                                .build()) {
                            replyProd.create();
                            replyProd.send(
                                    ("echo:" + body).getBytes(StandardCharsets.UTF_8),
                                    Map.of(StreamMessage.ATTR_CORRELATION_ID, corrId));
                        }
                        responder.ack(msg);
                    }

                    @Override
                    public void onError(Throwable throwable) {
                    }

                    @Override
                    public void onComplete() {
                    }
                });
                responder.subscribe();

                StreamMessage reply = client.requestReply(
                        requestTopic,
                        replyTopic,
                        "ping".getBytes(StandardCharsets.UTF_8),
                        Map.of("trace", "t-1"),
                        Duration.ofSeconds(10));

                assertEquals("echo:ping", new String(reply.payload(), StandardCharsets.UTF_8));
                assertTrue(reply.correlationId().isPresent());
            }

            String unservedReq = uniqueTopic("/default/rr_timeout_req");
            String unservedReply = uniqueTopic("/default/rr_timeout_rep");
            assertThrows(DanubeClientException.class, () -> client.requestReply(
                    unservedReq,
                    unservedReply,
                    "nobody-listening".getBytes(StandardCharsets.UTF_8),
                    null,
                    Duration.ofMillis(800)));
        }
    }
}

