package com.danubemessaging.client.it;

import com.danubemessaging.client.Consumer;
import com.danubemessaging.client.DanubeClient;
import com.danubemessaging.client.DispatchStrategy;
import com.danubemessaging.client.Producer;
import com.danubemessaging.client.SubType;
import com.danubemessaging.client.model.StreamMessage;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static com.danubemessaging.client.it.TestHelpers.*;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Key-Shared subscription integration tests.
 *
 * <ul>
 *   <li>keySharedBasic: key routing consistency (same key → same consumer)</li>
 *   <li>keySharedFiltering: deterministic filter routing with explicit filters on both consumers</li>
 * </ul>
 */
class KeySharedIT {

    @Test
    void keySharedBasic() throws Exception {
        DanubeClient client = newClient();
        String topic = uniqueTopic("/default/key_shared_basic_java");

        Producer producer = client.newProducer()
                .withTopic(topic)
                .withName("producer_ks_basic")
                .withDispatchStrategy(DispatchStrategy.RELIABLE)
                .build();
        producer.create();

        // Two consumers sharing the same Key-Shared subscription
        Consumer consumer1 = client.newConsumer()
                .withTopic(topic)
                .withConsumerName("cons_ks_1")
                .withSubscription("ks_sub_basic")
                .withSubscriptionType(SubType.KEY_SHARED)
                .build();
        consumer1.subscribe();

        Consumer consumer2 = client.newConsumer()
                .withTopic(topic)
                .withConsumerName("cons_ks_2")
                .withSubscription("ks_sub_basic")
                .withSubscriptionType(SubType.KEY_SHARED)
                .build();
        consumer2.subscribe();

        try {
            int messageCount = 10;

            // Tagged entries: (routingKey, consumerTag)
            List<String[]> entries = new CopyOnWriteArrayList<>();
            CountDownLatch done = new CountDownLatch(1);
            AtomicReference<Throwable> error = new AtomicReference<>();

            // Subscribe consumer1 (tag = "1")
            consumer1.receive().subscribe(new Flow.Subscriber<>() {
                private Flow.Subscription sub;

                @Override
                public void onSubscribe(Flow.Subscription subscription) {
                    this.sub = subscription;
                    subscription.request(Long.MAX_VALUE);
                }

                @Override
                public void onNext(StreamMessage item) {
                    try {
                        String key = item.routingKey() != null ? item.routingKey() : "";
                        consumer1.ack(item);
                        entries.add(new String[]{key, "1"});
                        if (entries.size() >= messageCount) done.countDown();
                    } catch (Throwable t) {
                        error.set(t);
                        done.countDown();
                    }
                }

                @Override
                public void onError(Throwable t) { error.set(t); done.countDown(); }

                @Override
                public void onComplete() {}
            });

            // Subscribe consumer2 (tag = "2")
            consumer2.receive().subscribe(new Flow.Subscriber<>() {
                private Flow.Subscription sub;

                @Override
                public void onSubscribe(Flow.Subscription subscription) {
                    this.sub = subscription;
                    subscription.request(Long.MAX_VALUE);
                }

                @Override
                public void onNext(StreamMessage item) {
                    try {
                        String key = item.routingKey() != null ? item.routingKey() : "";
                        consumer2.ack(item);
                        entries.add(new String[]{key, "2"});
                        if (entries.size() >= messageCount) done.countDown();
                    } catch (Throwable t) {
                        error.set(t);
                        done.countDown();
                    }
                }

                @Override
                public void onError(Throwable t) { error.set(t); done.countDown(); }

                @Override
                public void onComplete() {}
            });

            Thread.sleep(500);

            // Send messages with two different keys
            for (int i = 0; i < messageCount; i++) {
                String key = (i % 2 == 0) ? "keyA" : "keyB";
                String payload = "msg-" + i + "-key-" + key;
                producer.sendWithKey(payload.getBytes(), Map.of(), key);
            }

            assertTrue(done.await(15, TimeUnit.SECONDS),
                    "Timeout: received " + entries.size() + "/" + messageCount);

            if (error.get() != null) {
                fail("Error in subscriber: " + error.get().getMessage());
            }

            // Verify: all messages with same key went to the same consumer
            Map<String, String> keyToConsumer = new HashMap<>();
            for (String[] entry : entries) {
                String key = entry[0];
                String tag = entry[1];
                if (keyToConsumer.containsKey(key)) {
                    assertEquals(keyToConsumer.get(key), tag,
                            "key '" + key + "' was routed to consumer " + keyToConsumer.get(key) +
                                    " and " + tag + " — expected same consumer");
                } else {
                    keyToConsumer.put(key, tag);
                }
            }

            assertEquals(messageCount, entries.size());

        } finally {
            consumer1.close();
            consumer2.close();
            client.close();
        }
    }

    @Test
    void keySharedFiltering() throws Exception {
        DanubeClient client = newClient();
        String topic = uniqueTopic("/default/key_shared_filter_java");

        Producer producer = client.newProducer()
                .withTopic(topic)
                .withName("producer_ks_filter")
                .withDispatchStrategy(DispatchStrategy.RELIABLE)
                .build();
        producer.create();

        // Consumer A: only receives "payment" keys
        Consumer consumerA = client.newConsumer()
                .withTopic(topic)
                .withConsumerName("cons_ks_payments")
                .withSubscription("ks_sub_filter")
                .withSubscriptionType(SubType.KEY_SHARED)
                .withKeyFilter("payment")
                .build();
        consumerA.subscribe();

        // Consumer B: receives "ship*" and "invoice" keys
        Consumer consumerB = client.newConsumer()
                .withTopic(topic)
                .withConsumerName("cons_ks_logistics")
                .withSubscription("ks_sub_filter")
                .withSubscriptionType(SubType.KEY_SHARED)
                .withKeyFilter("ship*")
                .withKeyFilter("invoice")
                .build();
        consumerB.subscribe();

        try {
            // "payment" → consumer A, "shipping"/"invoice" → consumer B
            String[] keys = {"payment", "shipping", "payment", "invoice", "payment"};
            int totalMessages = keys.length;

            List<String> keysOnA = new CopyOnWriteArrayList<>();
            List<String> keysOnB = new CopyOnWriteArrayList<>();
            CountDownLatch done = new CountDownLatch(1);
            AtomicReference<Throwable> error = new AtomicReference<>();

            // Subscribe consumer A (tag = "A")
            consumerA.receive().subscribe(new Flow.Subscriber<>() {
                @Override
                public void onSubscribe(Flow.Subscription subscription) {
                    subscription.request(Long.MAX_VALUE);
                }

                @Override
                public void onNext(StreamMessage item) {
                    try {
                        String key = item.routingKey() != null ? item.routingKey() : "";
                        consumerA.ack(item);
                        keysOnA.add(key);
                        if (keysOnA.size() + keysOnB.size() >= totalMessages) done.countDown();
                    } catch (Throwable t) {
                        error.set(t);
                        done.countDown();
                    }
                }

                @Override
                public void onError(Throwable t) { error.set(t); done.countDown(); }

                @Override
                public void onComplete() {}
            });

            // Subscribe consumer B (tag = "B")
            consumerB.receive().subscribe(new Flow.Subscriber<>() {
                @Override
                public void onSubscribe(Flow.Subscription subscription) {
                    subscription.request(Long.MAX_VALUE);
                }

                @Override
                public void onNext(StreamMessage item) {
                    try {
                        String key = item.routingKey() != null ? item.routingKey() : "";
                        consumerB.ack(item);
                        keysOnB.add(key);
                        if (keysOnA.size() + keysOnB.size() >= totalMessages) done.countDown();
                    } catch (Throwable t) {
                        error.set(t);
                        done.countDown();
                    }
                }

                @Override
                public void onError(Throwable t) { error.set(t); done.countDown(); }

                @Override
                public void onComplete() {}
            });

            Thread.sleep(500);

            for (int i = 0; i < keys.length; i++) {
                String payload = "event-" + i + "-" + keys[i];
                producer.sendWithKey(payload.getBytes(), Map.of(), keys[i]);
            }

            assertTrue(done.await(15, TimeUnit.SECONDS),
                    "Timeout: received " + (keysOnA.size() + keysOnB.size()) + "/" + totalMessages);

            if (error.get() != null) {
                fail("Error in subscriber: " + error.get().getMessage());
            }

            // Verify: consumer A should only have "payment" keys
            for (String k : keysOnA) {
                assertEquals("payment", k,
                        "consumer A (filter: payment) received key '" + k + "'");
            }

            // Verify: consumer B should only have "shipping" or "invoice" keys
            for (String k : keysOnB) {
                assertTrue(k.equals("shipping") || k.equals("invoice"),
                        "consumer B (filter: ship*, invoice) received key '" + k + "'");
            }

            // We sent 3 "payment" + 1 "shipping" + 1 "invoice"
            assertEquals(3, keysOnA.size(),
                    "expected 3 messages on consumer A, got " + keysOnA.size());
            assertEquals(2, keysOnB.size(),
                    "expected 2 messages on consumer B, got " + keysOnB.size());

        } finally {
            consumerA.close();
            consumerB.close();
            client.close();
        }
    }
}
