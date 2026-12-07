package com.danubemessaging.client.model;

/**
 * Response from {@code cancelTaskTree} on a topic.
 *
 * @param requestId       broker request ID
 * @param cancelled       whether the cancellation marker was recorded
 * @param evictedInFlight number of in-flight messages evicted due to cancellation
 */
public record CancelTaskTreeResult(long requestId, boolean cancelled, int evictedInFlight) {
}

