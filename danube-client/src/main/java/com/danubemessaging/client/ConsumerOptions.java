package com.danubemessaging.client;

import java.util.List;

/**
 * Immutable consumer configuration.
 */
public record ConsumerOptions(
        String topic,
        String consumerName,
        String subscription,
        SubType subType,
        List<String> keyFilters,
        ConsumerEventListener eventListener,
        int maxRetries,
        long baseBackoffMs,
        long maxBackoffMs) {
}
