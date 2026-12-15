package com.danubemessaging.client.it;

import com.danubemessaging.client.DanubeClient;
import com.danubemessaging.client.Producer;
import com.danubemessaging.client.SchemaRegistryClient;
import com.danubemessaging.client.errors.DanubeClientException;
import com.danubemessaging.client.schema.SchemaInfo;
import com.danubemessaging.client.schema.SchemaType;
import com.danubemessaging.client.schema.ValidationPolicy;
import io.grpc.Status;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

import static com.danubemessaging.client.it.TestHelpers.newClient;
import static com.danubemessaging.client.it.TestHelpers.uniqueTopic;
import static org.junit.jupiter.api.Assertions.*;

/** Schema registry v2: subject lookups, soft and permanent deletes, primitive types. */
class SchemaRegistryV2IT {

    private static final byte[] JSON_V1 = "{\"type\":\"object\",\"properties\":{\"id\":{\"type\":\"integer\"}}}"
            .getBytes(StandardCharsets.UTF_8);

    private static void registerJson(SchemaRegistryClient schemaClient, String subject) {
        schemaClient.registerSchema(schemaClient.newRegistration()
                .withSubject(subject)
                .withSchemaType(SchemaType.JSON_SCHEMA)
                .withSchemaDefinition(JSON_V1));
    }

    @Test
    void softDeletedVersionStillReadableBySubject() {
        String subject = uniqueTopic("it-soft-delete");
        try (DanubeClient client = newClient()) {
            SchemaRegistryClient schemaClient = client.newSchemaRegistry();
            registerJson(schemaClient, subject);

            assertTrue(schemaClient.deleteSubject(subject, false, false).success());

            SchemaInfo info = schemaClient.getSubjectVersion(subject, 1);
            assertEquals(1, info.version());
            assertArrayEquals(JSON_V1, info.schemaDefinition(), "schema comes back exactly as registered");
            assertTrue(schemaClient.listSubjects().stream().noneMatch(s -> s.subject().equals(subject)),
                    "a soft-deleted subject is not listed");
        }
    }

    @Test
    void permanentDeleteRefusedWhileTopicUsesSubject() {
        String subject = uniqueTopic("it-in-use");
        String topic = uniqueTopic("/default/it_in_use");
        try (DanubeClient client = newClient()) {
            SchemaRegistryClient schemaClient = client.newSchemaRegistry();
            registerJson(schemaClient, subject);
            try (Producer producer = client.newProducer().withTopic(topic).withName("in_use_producer").build()) {
                producer.create();
            }
            schemaClient.configureTopicSchema(topic, subject, ValidationPolicy.NONE, false);

            DanubeClientException refused = assertThrows(DanubeClientException.class,
                    () -> schemaClient.deleteSubject(subject, true, false));
            assertEquals(Status.Code.FAILED_PRECONDITION, Status.fromThrowable(refused.getCause()).getCode());

            assertTrue(schemaClient.deleteSubject(subject, true, true).success());
        }
    }

    @Test
    void primitiveTypesRegisterWithoutDefinition() {
        String subject = uniqueTopic("it-number");
        try (DanubeClient client = newClient()) {
            SchemaRegistryClient schemaClient = client.newSchemaRegistry();
            schemaClient.registerSchema(schemaClient.newRegistration()
                    .withSubject(subject)
                    .withSchemaType(SchemaType.NUMBER));

            SchemaInfo info = schemaClient.getLatestSchema(subject);
            assertEquals(SchemaType.NUMBER, info.schemaType());
            assertEquals(0, info.schemaDefinition().length);
        }
    }

    @Test
    void unknownSubjectFailsCreate() {
        try (DanubeClient client = newClient();
                Producer producer = client.newProducer()
                        .withTopic(uniqueTopic("/default/it_unknown_subject"))
                        .withName("unknown_subject_producer")
                        .withSchemaLatest(uniqueTopic("it-missing-subject"))
                        .build()) {
            assertThrows(DanubeClientException.class, producer::create);
        }
    }
}
