import com.danubemessaging.client.DanubeClient;
import com.danubemessaging.client.Producer;
import com.danubemessaging.client.SchemaRegistryClient;
import com.danubemessaging.client.schema.SchemaType;
import java.nio.charset.StandardCharsets;

/**
 * Example: register a schema and create a producer bound to the latest schema version.
 */
public final class SchemaRegistryProducerExample {
    private static final String BROKER_URL = System.getenv()
            .getOrDefault("DANUBE_BROKER_URL", "http://127.0.0.1:6650");

    private SchemaRegistryProducerExample() {
    }

    public static void main(String[] args) {
        DanubeClient client = DanubeClient.builder()
                .serviceUrl(BROKER_URL)
                .build();

        try {
            SchemaRegistryClient registry = client.newSchemaRegistry();
            byte[] schemaBytes = "{\"type\":\"object\",\"properties\":{\"id\":{\"type\":\"string\"}},\"required\":[\"id\"]}"
                    .getBytes(StandardCharsets.UTF_8);

            registry.registerSchema(
                    registry.newRegistration()
                            .withSubject("/default/user-events")
                            .withSchemaType(SchemaType.JSON_SCHEMA)
                            .withSchemaDefinition(schemaBytes)
                            .withDescription("Example user event schema")
                            .withCreatedBy("schema-registry-producer-example")
                            .addTag("example")
                            .addTag("v1"));

            Producer producer = client.newProducer()
                    .withTopic("/default/user-events")
                    .withName("example-producer")
                    .withSchemaLatest("/default/user-events")
                    .build();

            producer.create();
            producer.send("{\"id\":\"u-100\"}".getBytes(StandardCharsets.UTF_8), null);
            producer.close();
        } finally {
            client.close();
        }
    }
}
