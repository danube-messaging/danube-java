package com.danubemessaging.client.it;

import com.danubemessaging.client.Consumer;
import com.danubemessaging.client.DanubeClient;
import com.danubemessaging.client.Producer;
import com.danubemessaging.client.SubType;
import com.danubemessaging.client.model.CancelTaskTreeResult;
import com.danubemessaging.client.model.ExtendVisibilityResult;
import com.danubemessaging.client.model.ReportProgressResult;
import com.danubemessaging.client.model.StreamMessage;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static com.danubemessaging.client.it.TestHelpers.newClient;
import static com.danubemessaging.client.it.TestHelpers.uniqueTopic;
import static org.junit.jupiter.api.Assertions.*;

class AgentPrimitivesIT {

    @Test
    void extendLeaseReportProgressAndCancelTaskTreeWorkEndToEnd() throws Exception {
        String topic = uniqueTopic("/default/agent_primitives");

        try (DanubeClient client = newClient();
             Producer producer = client.newProducer()
                     .withTopic(topic)
                     .withName("agent-producer")
                     .withReliableDispatch()
                     .build();
             Consumer consumer = client.newConsumer()
                     .withTopic(topic)
                     .withConsumerName("agent-worker")
                     .withSubscription("agent-sub")
                     .withSubscriptionType(SubType.EXCLUSIVE)
                     .build()) {

            producer.create();
            var collector = new TestHelpers.MessageCollector(1);
            consumer.receive().subscribe(collector);
            consumer.subscribe();
            Thread.sleep(300);

            producer.send("long-running-task".getBytes(StandardCharsets.UTF_8),
                    Map.of(StreamMessage.ATTR_ROOT_MSG_ID, "root-task-123"));

            assertTrue(collector.latch.await(10, TimeUnit.SECONDS), "Timeout waiting for task message");
            StreamMessage msg = collector.messages.getFirst();

            ExtendVisibilityResult extended = consumer.extendLease(msg, 30_000L);
            assertTrue(extended.success(), "extendLease should succeed on in-flight message");
            assertTrue(extended.newDeadlineMs() > 0, "newDeadlineMs should be positive");

            ReportProgressResult progress = consumer.reportProgress(
                    msg,
                    "checkpoint-step-1".getBytes(StandardCharsets.UTF_8),
                    30_000L);
            assertTrue(progress.accepted(), "reportProgress should accept valid checkpoint");

            CancelTaskTreeResult cancelled = consumer.cancelTaskTree(topic, "root-task-123", "it-test");
            assertNotNull(cancelled);

            consumer.ack(msg);
        }
    }
}

