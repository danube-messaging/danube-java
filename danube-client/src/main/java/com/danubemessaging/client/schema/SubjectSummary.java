package com.danubemessaging.client.schema;

import java.util.List;

/**
 * Summary entry returned by {@link com.danubemessaging.client.SchemaRegistryClient#listSubjects()}.
 */
public record SubjectSummary(
        String subject,
        SchemaType schemaType,
        int latestVersion,
        CompatibilityMode compatibilityMode,
        long schemaId,
        List<String> tags) {

    public SubjectSummary {
        tags = tags == null ? List.of() : List.copyOf(tags);
    }
}

