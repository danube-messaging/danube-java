package com.danubemessaging.client.it;

import com.danubemessaging.client.Consumer;
import com.danubemessaging.client.DanubeClient;
import com.danubemessaging.client.Producer;
import com.danubemessaging.client.SubType;
import com.danubemessaging.client.model.StreamMessage;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static com.danubemessaging.client.it.TestHelpers.newClient;
import static com.danubemessaging.client.it.TestHelpers.uniqueTopic;
import static org.junit.jupiter.api.Assertions.*;

class DeliveryCountIT {

    @Test
    void deliveryCountIncrementsOnRedelivery() throws Exception {
        String topic = uniqueTopic("/default/delivery_count");

        try (DanubeClient client = newClient();
             Producer producer = client.newProducer()
                     .withTopic(topic)
                     .withName("dc-producer")
                     .withReliableDispatch()
                     .build();
             Consumer consumer = client.newConsumer()
                     .withTopic(topic)
                     .withConsumerName("dc-consumer")
                     .withSubscription("dc-sub")
                     .withSubscriptionType(SubType.EXCLUSIVE)
                     .build()) {

            producer.create();

            AtomicInteger seen = new AtomicInteger();
            AtomicReference<StreamMessage> first = new AtomicReference<>();
            AtomicReference<StreamMessage> second = new AtomicReference<>();
            AtomicReference<Throwable> error = new AtomicReference<>();
            CountDownLatch done = new CountDownLatch(1);

            consumer.receive().subscribe(new TestHelpers.MessageCollector(2) {
                @Override
                public void onNext(StreamMessage item) {
                    try {
                        int count = seen.incrementAndGet();
                        if (count == 1) {
                            first.set(item);
                            consumer.nack(item, 100L, "trigger redelivery");
                        } else if (count == 2) {
                            second.set(item);
                            consumer.ack(item);
                            done.countDown();
                        }
                    } catch (Throwable t) {
                        error.set(t);
                        done.countDown();
                    }
                }
            });
            consumer.subscribe();
            Thread.sleep(300);

            producer.send("check-delivery-count".getBytes(StandardCharsets.UTF_8), Map.of());

            assertTrue(done.await(15, TimeUnit.SECONDS),
                    "Timed out waiting for redelivery; seen=" + seen.get());
            if (error.get() != null) {
                fail("Subscriber failed", error.get());
            }

            assertEquals(1, first.get().deliveryCount());
            assertTrue(second.get().deliveryCount() >= 2,
                    "Expected redelivery count >= 2, got " + second.get().deliveryCount());
            assertEquals(first.get().messageId().topicOffset(), second.get().messageId().topicOffset());
        }
    }
}

