package com.danubemessaging.client.schema;

import com.danubemessaging.client.errors.DanubeClientException;

/**
 * Supported schema types in Danube schema registry.
 */
public enum SchemaType {
    AVRO("avro"),
    JSON_SCHEMA("json_schema"),
    BYTES("bytes"),
    STRING("string"),
    /** A number as UTF-8 decimal text, e.g. {@code 21.5} or {@code -3} (no whitespace, NaN or infinity). */
    NUMBER("number");

    private final String wireValue;

    SchemaType(String wireValue) {
        this.wireValue = wireValue;
    }

    public String toWireValue() {
        return wireValue;
    }

    /** Whether the type carries a schema definition: JSON Schema and Avro do, the others take none. */
    public boolean hasDefinition() {
        return this == AVRO || this == JSON_SCHEMA;
    }

    public static SchemaType fromWireValue(String wireValue) {
        if (wireValue == null || wireValue.isBlank()) {
            throw new DanubeClientException("Schema type is required");
        }

        for (SchemaType value : values()) {
            if (value.wireValue.equals(wireValue)) {
                return value;
            }
        }

        throw new DanubeClientException("Unsupported schema type '" + wireValue + "'; use json_schema, avro, string, number, or bytes");
    }
}
