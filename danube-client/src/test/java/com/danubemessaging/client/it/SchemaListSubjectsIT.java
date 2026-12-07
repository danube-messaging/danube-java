package com.danubemessaging.client.it;

import com.danubemessaging.client.DanubeClient;
import com.danubemessaging.client.SchemaRegistryClient;
import com.danubemessaging.client.schema.SchemaRegistration;
import com.danubemessaging.client.schema.SchemaType;
import com.danubemessaging.client.schema.SubjectSummary;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.List;

import static com.danubemessaging.client.it.TestHelpers.newClient;
import static org.junit.jupiter.api.Assertions.*;

class SchemaListSubjectsIT {

    @Test
    void listSubjectsIncludesRegisteredSubject() {
        String subject = "it-list-subjects-" + System.currentTimeMillis();
        byte[] schemaDef = "{\"type\":\"object\",\"properties\":{\"id\":{\"type\":\"string\"}}}"
                .getBytes(StandardCharsets.UTF_8);

        try (DanubeClient client = newClient()) {
            SchemaRegistryClient schemaClient = client.newSchemaRegistry();
            SchemaRegistration reg = schemaClient.registerSchema(
                    schemaClient.newRegistration()
                            .withSubject(subject)
                            .withSchemaType(SchemaType.JSON_SCHEMA)
                            .withSchemaDefinition(schemaDef)
                            .addTag("java")
                            .addTag("v1"));

            List<SubjectSummary> subjects = schemaClient.listSubjects();
            SubjectSummary match = subjects.stream()
                    .filter(s -> s.subject().equals(subject))
                    .findFirst()
                    .orElse(null);

            assertNotNull(match, "Registered subject should be returned by listSubjects()");
            assertEquals(SchemaType.JSON_SCHEMA, match.schemaType());
            assertTrue(match.latestVersion() >= 1);
            assertEquals(reg.schemaId(), match.schemaId());
            assertTrue(match.tags().contains("java"));
        }
    }
}

