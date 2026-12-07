package com.danubemessaging.client.it;

import com.danubemessaging.client.Consumer;
import com.danubemessaging.client.DanubeClient;
import com.danubemessaging.client.Producer;
import com.danubemessaging.client.SubType;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static com.danubemessaging.client.it.TestHelpers.newClient;
import static com.danubemessaging.client.it.TestHelpers.uniqueTopic;
import static org.junit.jupiter.api.Assertions.*;

class ProducerAutoDiscoveryIT {

    @Test
    void autoDiscoversExistingPartitionsWhenWithPartitionsOmitted() throws Exception {
        String topic = uniqueTopic("/default/auto_discover_parts");

        try (DanubeClient client = newClient()) {
            try (Producer initializer = client.newProducer()
                    .withTopic(topic)
                    .withName("part-init")
                    .withPartitions(3)
                    .build()) {
                initializer.create();
            }

            try (Consumer consumer = client.newConsumer()
                    .withTopic(topic)
                    .withConsumerName("part-auto-consumer")
                    .withSubscription("part-auto-sub")
                    .withSubscriptionType(SubType.EXCLUSIVE)
                    .build()) {
                var collector = new TestHelpers.MessageCollector(9);
                consumer.receive().subscribe(collector);
                consumer.subscribe();
                Thread.sleep(400);

                try (Producer autoProducer = client.newProducer()
                        .withTopic(topic)
                        .withName("part-auto-producer")
                        .build()) {
                    autoProducer.create();
                    for (int i = 0; i < 9; i++) {
                        autoProducer.send(("msg-" + i).getBytes(StandardCharsets.UTF_8), Map.of());
                    }
                }

                assertTrue(collector.latch.await(15, TimeUnit.SECONDS),
                        "Expected 9 messages across 3 auto-discovered partitions");

                Set<String> seenPartitions = collector.messages.stream()
                        .map(m -> m.messageId().topicName())
                        .collect(Collectors.toSet());
                assertEquals(3, seenPartitions.size(),
                        "Messages should distribute across all 3 discovered partitions: " + seenPartitions);

                for (var msg : collector.messages) {
                    consumer.ack(msg);
                }
            }
        }
    }
}

