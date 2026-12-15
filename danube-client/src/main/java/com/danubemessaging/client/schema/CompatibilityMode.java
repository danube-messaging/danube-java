package com.danubemessaging.client.schema;

import com.danubemessaging.client.errors.DanubeClientException;

/**
 * Compatibility policy used by schema registry subjects.
 */
public enum CompatibilityMode {
    NONE("none"),
    BACKWARD("backward"),
    FORWARD("forward"),
    FULL("full");

    private final String wireValue;

    CompatibilityMode(String wireValue) {
        this.wireValue = wireValue;
    }

    public String toWireValue() {
        return wireValue;
    }

    public static CompatibilityMode fromWireValue(String wireValue) {
        if (wireValue == null || wireValue.isBlank()) {
            return NONE;
        }

        for (CompatibilityMode value : values()) {
            if (value.wireValue.equals(wireValue)) {
                return value;
            }
        }

        throw new DanubeClientException("Unsupported compatibility mode '" + wireValue + "'; use none, backward, forward or full");
    }
}
