import com.danubemessaging.client.Consumer;
import com.danubemessaging.client.DanubeClient;
import com.danubemessaging.client.SubType;
import com.danubemessaging.client.model.StreamMessage;

import java.util.concurrent.Flow;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Key-Shared filtered consumer example: subscribes with KEY_SHARED type and
 * key filters so this consumer only receives messages whose routing key
 * matches "payment" or "invoice".
 *
 * Run KeySharedProducer.java in a separate terminal.
 *
 * Prerequisites: Danube broker running on localhost:6650
 *   cd docker && docker compose up -d
 */
public class KeySharedFilteredConsumer {

    private static final String BROKER_URL = System.getenv().getOrDefault("DANUBE_BROKER_URL", "http://127.0.0.1:6650");
    private static final String TOPIC = "/default/topic_key_shared";

    public static void main(String[] args) throws Exception {
        DanubeClient client = DanubeClient.builder()
                .serviceUrl(BROKER_URL)
                .build();

        Consumer consumer = client.newConsumer()
                .withTopic(TOPIC)
                .withConsumerName("consumer_payments_only")
                .withSubscription("sub_key_shared")
                .withSubscriptionType(SubType.KEY_SHARED)
                .withKeyFilter("payment")
                .withKeyFilter("invoice")
                .build();

        consumer.subscribe();
        System.out.println("Key-Shared filtered consumer created (filters: payment, invoice)");

        AtomicBoolean running = new AtomicBoolean(true);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            running.set(false);
            consumer.close();
            client.close();
            System.out.println("Consumer closed");
        }));

        consumer.receive().subscribe(new Flow.Subscriber<>() {
            private Flow.Subscription subscription;

            @Override
            public void onSubscribe(Flow.Subscription subscription) {
                this.subscription = subscription;
                subscription.request(Long.MAX_VALUE);
            }

            @Override
            public void onNext(StreamMessage item) {
                String routingKey = item.routingKey() != null ? item.routingKey() : "";
                System.out.printf("Received: key=%s payload=%s%n",
                        routingKey,
                        new String(item.payload()));
                consumer.ack(item);
            }

            @Override
            public void onError(Throwable throwable) {
                System.err.println("Error: " + throwable.getMessage());
            }

            @Override
            public void onComplete() {
                System.out.println("Stream completed");
            }
        });

        // Keep main thread alive
        while (running.get()) {
            Thread.sleep(1000);
        }
    }
}
