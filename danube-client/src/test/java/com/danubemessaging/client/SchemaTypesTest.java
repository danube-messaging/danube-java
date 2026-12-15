package com.danubemessaging.client;

import com.danubemessaging.client.errors.DanubeClientException;
import com.danubemessaging.client.schema.CompatibilityMode;
import com.danubemessaging.client.schema.SchemaRegistrationRequest;
import com.danubemessaging.client.schema.SchemaType;
import java.util.List;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class SchemaTypesTest {

    @Test
    void schemaTypesParseOnlyExactLowercaseNames() {
        assertEquals(SchemaType.JSON_SCHEMA, SchemaType.fromWireValue("json_schema"));
        for (String old : List.of("protobuf", "JSON_SCHEMA", "jsonschema", "Avro")) {
            assertThrows(DanubeClientException.class, () -> SchemaType.fromWireValue(old), old);
        }
    }

    @Test
    void onlyJsonSchemaAndAvroCarryADefinition() {
        for (SchemaType type : SchemaType.values()) {
            assertEquals(type == SchemaType.AVRO || type == SchemaType.JSON_SCHEMA, type.hasDefinition(), type.name());
        }
    }

    @Test
    void compatibilityModesParseOnlyExactLowercaseNames() {
        assertEquals(CompatibilityMode.BACKWARD, CompatibilityMode.fromWireValue("backward"));
        assertThrows(DanubeClientException.class, () -> CompatibilityMode.fromWireValue("BACKWARD"));
    }

    @Test
    void registrationRequiresDataOnlyForJsonSchemaAndAvro() {
        assertThrows(DanubeClientException.class,
                () -> new SchemaRegistrationRequest("s", SchemaType.AVRO, new byte[0], "", "", List.of()));
        assertThrows(DanubeClientException.class,
                () -> new SchemaRegistrationRequest("s", SchemaType.STRING, new byte[] {1}, "", "", List.of()));
        assertDoesNotThrow(
                () -> new SchemaRegistrationRequest("s", SchemaType.NUMBER, null, "", "", List.of()));
    }
}
