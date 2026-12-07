package com.danubemessaging.client.it;

import com.danubemessaging.client.Consumer;
import com.danubemessaging.client.DanubeClient;
import com.danubemessaging.client.InitialPosition;
import com.danubemessaging.client.Producer;
import com.danubemessaging.client.SubType;
import com.danubemessaging.client.errors.DanubeClientException;
import com.danubemessaging.client.model.StreamMessage;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static com.danubemessaging.client.it.TestHelpers.newClient;
import static com.danubemessaging.client.it.TestHelpers.uniqueTopic;
import static org.junit.jupiter.api.Assertions.*;

class InitialPositionIT {

    @Test
    void earliestReadsRetainedMessagesWhileLatestSkipsThem() throws Exception {
        String topic = uniqueTopic("/default/initial_position_reliable");

        try (DanubeClient client = newClient()) {
            try (Producer producer = client.newProducer()
                    .withTopic(topic)
                    .withName("init-pos-producer")
                    .withReliableDispatch()
                    .build()) {
                producer.create();
                for (int i = 0; i < 3; i++) {
                    producer.send(("msg-" + i).getBytes(StandardCharsets.UTF_8), Map.of());
                }
            }

            try (Consumer earliest = client.newConsumer()
                    .withTopic(topic)
                    .withConsumerName("c-earliest")
                    .withSubscription("sub-earliest")
                    .withSubscriptionType(SubType.EXCLUSIVE)
                    .withInitialPosition(InitialPosition.EARLIEST)
                    .build()) {
                var collector = new TestHelpers.MessageCollector(3);
                earliest.receive().subscribe(collector);
                earliest.subscribe();

                assertTrue(collector.latch.await(10, TimeUnit.SECONDS),
                        "Expected 3 retained messages on EARLIEST subscription");
                List<String> payloads = collector.messages.stream()
                        .map(m -> new String(m.payload(), StandardCharsets.UTF_8))
                        .toList();
                assertEquals(List.of("msg-0", "msg-1", "msg-2"), payloads);
                for (StreamMessage m : collector.messages) {
                    earliest.ack(m);
                }
            }

            try (Consumer latest = client.newConsumer()
                    .withTopic(topic)
                    .withConsumerName("c-latest")
                    .withSubscription("sub-latest")
                    .withSubscriptionType(SubType.EXCLUSIVE)
                    .withInitialPosition(InitialPosition.LATEST)
                    .build()) {
                var collector = new TestHelpers.MessageCollector(1);
                latest.receive().subscribe(collector);
                latest.subscribe();

                Thread.sleep(500);
                assertTrue(collector.messages.isEmpty(),
                        "LATEST subscription should not receive messages published before subscribe");

                try (Producer tailProducer = client.newProducer()
                        .withTopic(topic)
                        .withName("init-pos-tail-producer")
                        .withReliableDispatch()
                        .build()) {
                    tailProducer.create();
                    tailProducer.send("after-subscribe".getBytes(StandardCharsets.UTF_8), Map.of());
                }

                assertTrue(collector.latch.await(10, TimeUnit.SECONDS),
                        "Expected message published after LATEST subscribe");
                assertEquals("after-subscribe",
                        new String(collector.messages.getFirst().payload(), StandardCharsets.UTF_8));
                latest.ack(collector.messages.getFirst());
            }
        }
    }

    @Test
    void earliestRejectedOnNonReliableTopic() {
        String topic = uniqueTopic("/default/initial_position_non_reliable");

        try (DanubeClient client = newClient()) {
            try (Producer producer = client.newProducer()
                    .withTopic(topic)
                    .withName("non-rel-producer")
                    .build()) {
                producer.create();
            }

            try (Consumer consumer = client.newConsumer()
                    .withTopic(topic)
                    .withConsumerName("c-earliest-invalid")
                    .withSubscription("sub-earliest-invalid")
                    .withSubscriptionType(SubType.EXCLUSIVE)
                    .withInitialPosition(InitialPosition.EARLIEST)
                    .build()) {
                assertThrows(DanubeClientException.class, consumer::subscribe);
            }
        }
    }
}

