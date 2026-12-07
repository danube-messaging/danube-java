package com.danubemessaging.client.it;

import com.danubemessaging.client.Consumer;
import com.danubemessaging.client.DanubeClient;
import com.danubemessaging.client.Producer;
import com.danubemessaging.client.SubType;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static com.danubemessaging.client.it.TestHelpers.newClient;
import static com.danubemessaging.client.it.TestHelpers.uniqueTopic;
import static org.junit.jupiter.api.Assertions.*;

class ConsumerCloseIT {

    @Test
    void exclusiveHandoverWorksImmediatelyAfterClose() throws Exception {
        String topic = uniqueTopic("/default/consumer_close");
        String subscription = "exclusive-handover-sub";

        try (DanubeClient client = newClient();
             Producer producer = client.newProducer()
                     .withTopic(topic)
                     .withName("close-it-producer")
                     .build()) {
            producer.create();

            Consumer first = client.newConsumer()
                    .withTopic(topic)
                    .withConsumerName("consumer-1")
                    .withSubscription(subscription)
                    .withSubscriptionType(SubType.EXCLUSIVE)
                    .build();
            var c1Collector = new TestHelpers.MessageCollector(1);
            first.receive().subscribe(c1Collector);
            first.subscribe();
            Thread.sleep(300);

            producer.send("first".getBytes(StandardCharsets.UTF_8), Map.of());
            assertTrue(c1Collector.latch.await(10, TimeUnit.SECONDS));
            first.ack(c1Collector.messages.getFirst());

            // Graceful CloseConsumer releases the exclusive lock immediately
            first.close();

            try (Consumer second = client.newConsumer()
                    .withTopic(topic)
                    .withConsumerName("consumer-2")
                    .withSubscription(subscription)
                    .withSubscriptionType(SubType.EXCLUSIVE)
                    .build()) {
                var c2Collector = new TestHelpers.MessageCollector(1);
                second.receive().subscribe(c2Collector);
                second.subscribe();
                Thread.sleep(300);

                producer.send("second".getBytes(StandardCharsets.UTF_8), Map.of());
                assertTrue(c2Collector.latch.await(10, TimeUnit.SECONDS),
                        "Second exclusive consumer should receive messages immediately after close");
                assertEquals("second",
                        new String(c2Collector.messages.getFirst().payload(), StandardCharsets.UTF_8));
                second.ack(c2Collector.messages.getFirst());
            }
        }
    }
}

