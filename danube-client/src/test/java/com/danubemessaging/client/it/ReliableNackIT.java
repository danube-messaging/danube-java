package com.danubemessaging.client.it;

import com.danubemessaging.client.Consumer;
import com.danubemessaging.client.DanubeClient;
import com.danubemessaging.client.DispatchStrategy;
import com.danubemessaging.client.Producer;
import com.danubemessaging.client.SubType;
import com.danubemessaging.client.model.StreamMessage;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static com.danubemessaging.client.it.TestHelpers.*;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Reliable nack tests: verify that nacking a message on a reliable-dispatch
 * topic causes the broker to redeliver the same message.
 */
class ReliableNackIT {

    private void runReliableNack(String topicPrefix, SubType subType) throws Exception {
        DanubeClient client = newClient();
        String topic = uniqueTopic(topicPrefix);

        Producer producer = client.newProducer()
                .withTopic(topic)
                .withName("producer_reliable_nack")
                .withDispatchStrategy(DispatchStrategy.RELIABLE)
                .build();
        producer.create();

        Consumer consumer = client.newConsumer()
                .withTopic(topic)
                .withConsumerName("cons_rel_nack")
                .withSubscription("rel_sub_nack")
                .withSubscriptionType(subType)
                .build();
        consumer.subscribe();

        try {
            byte[] payload = "nack-redelivery-test".getBytes();

            AtomicReference<StreamMessage> firstDelivery = new AtomicReference<>();
            AtomicReference<StreamMessage> redelivery = new AtomicReference<>();
            AtomicReference<Throwable> error = new AtomicReference<>();
            AtomicInteger deliveryCount = new AtomicInteger();
            CountDownLatch done = new CountDownLatch(1);

            consumer.receive().subscribe(new TestHelpers.MessageCollector(2) {
                @Override
                public void onNext(StreamMessage item) {
                    try {
                        int count = deliveryCount.incrementAndGet();
                        if (count == 1) {
                            // First delivery — nack it
                            firstDelivery.set(item);
                            assertArrayEquals(payload, item.payload(), "first delivery payload mismatch");
                            consumer.nack(item, 0L, "testing nack redelivery");
                        } else if (count == 2) {
                            // Redelivered message — verify and ack
                            redelivery.set(item);
                            assertArrayEquals(payload, item.payload(), "redelivered payload mismatch");
                            assertEquals(firstDelivery.get().messageId().topicOffset(),
                                    item.messageId().topicOffset(),
                                    "redelivered message should have same offset");
                            consumer.ack(item);
                            done.countDown();
                        }
                    } catch (Throwable t) {
                        error.set(t);
                        done.countDown();
                    }
                }
            });

            Thread.sleep(400);

            producer.send(payload, Map.of());

            assertTrue(done.await(15, TimeUnit.SECONDS),
                    "Timeout: received " + deliveryCount.get() + "/2 deliveries");

            if (error.get() != null) {
                fail("Assertion failed in subscriber: " + error.get().getMessage());
            }

            assertNotNull(firstDelivery.get(), "first delivery should not be null");
            assertNotNull(redelivery.get(), "redelivery should not be null");
        } finally {
            consumer.close();
            client.close();
        }
    }

    @Test
    void reliableNackExclusive() throws Exception {
        runReliableNack("/default/reliable_nack_exclusive", SubType.EXCLUSIVE);
    }

    @Test
    void reliableNackShared() throws Exception {
        runReliableNack("/default/reliable_nack_shared", SubType.SHARED);
    }
}
