import com.danubemessaging.client.Consumer;
import com.danubemessaging.client.DanubeClient;
import com.danubemessaging.client.Producer;
import com.danubemessaging.client.SubType;
import com.danubemessaging.client.model.StreamMessage;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.Flow;

/**
 * Request-reply example showing a worker consuming from a request topic and
 * replying to the caller's {@code replyTo()} address with a matching
 * {@code correlationId()}.
 *
 * Prerequisites: Danube broker running on 127.0.0.1:6650
 *   cd docker && docker compose up -d
 */
public class RequestReplyExample {

    private static final String BROKER_URL = System.getenv()
            .getOrDefault("DANUBE_BROKER_URL", "http://127.0.0.1:6650");
    private static final String REQUEST_TOPIC = "/default/rr_requests";
    private static final String REPLY_TOPIC = "/default/rr_replies";

    public static void main(String[] args) throws Exception {
        try (DanubeClient client = DanubeClient.builder().serviceUrl(BROKER_URL).build()) {
            // Initialize request topic before starting worker consumer
            try (Producer requestInit = client.newProducer()
                    .withTopic(REQUEST_TOPIC)
                    .withName("rr-init")
                    .build()) {
                requestInit.create();
            }

            Consumer responder = client.newConsumer()
                    .withTopic(REQUEST_TOPIC)
                    .withConsumerName("rr-responder")
                    .withSubscription("rr-workers")
                    .withSubscriptionType(SubType.SHARED)
                    .build();

            responder.receive().subscribe(new Flow.Subscriber<>() {
                @Override
                public void onSubscribe(Flow.Subscription subscription) {
                    subscription.request(Long.MAX_VALUE);
                }

                @Override
                public void onNext(StreamMessage msg) {
                    String corrId = msg.correlationId().orElse("");
                    String replyTo = msg.replyTo().orElse(REPLY_TOPIC);
                    String body = new String(msg.payload(), StandardCharsets.UTF_8);

                    try (Producer replyProducer = client.newProducer()
                            .withTopic(replyTo)
                            .withName("rr-reply-" + corrId)
                            .build()) {
                        replyProducer.create();
                        replyProducer.send(
                                ("echo:" + body).getBytes(StandardCharsets.UTF_8),
                                Map.of(StreamMessage.ATTR_CORRELATION_ID, corrId));
                    }
                    responder.ack(msg);
                }

                @Override
                public void onError(Throwable throwable) {
                    System.err.println("Responder error: " + throwable.getMessage());
                }

                @Override
                public void onComplete() {
                }
            });

            responder.subscribe();
            try {
                StreamMessage reply = client.requestReply(
                        REQUEST_TOPIC,
                        REPLY_TOPIC,
                        "ping".getBytes(StandardCharsets.UTF_8),
                        Map.of("trace", "example-1"),
                        Duration.ofSeconds(10));

                System.out.printf("Received reply: payload='%s' correlationId=%s%n",
                        new String(reply.payload(), StandardCharsets.UTF_8),
                        reply.correlationId().orElse(""));
            } finally {
                responder.close();
            }
        }
    }
}

