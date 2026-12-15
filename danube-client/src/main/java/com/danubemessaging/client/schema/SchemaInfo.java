package com.danubemessaging.client.schema;

import java.util.List;

/**
 * A schema version. {@code schemaDefinition} holds the schema exactly as registered
 * (JSON Schema or Avro JSON); it is empty for string, number and bytes.
 */
public record SchemaInfo(
        long schemaId,
        int version,
        String subject,
        SchemaType schemaType,
        byte[] schemaDefinition,
        String description,
        long createdAt,
        String createdBy,
        List<String> tags,
        String fingerprint,
        CompatibilityMode compatibilityMode) {

    public SchemaInfo {
        schemaDefinition = schemaDefinition == null ? new byte[0] : schemaDefinition.clone();
        tags = tags == null ? List.of() : List.copyOf(tags);
    }

    @Override
    public byte[] schemaDefinition() {
        return schemaDefinition.clone();
    }
}
