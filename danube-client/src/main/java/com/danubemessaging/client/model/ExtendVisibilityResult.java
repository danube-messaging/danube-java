package com.danubemessaging.client.model;

/**
 * Response from {@code extendLease} on an in-flight message.
 *
 * @param requestId     broker request ID
 * @param success       whether the lease extension succeeded
 * @param newDeadlineMs updated ack visibility deadline timestamp in epoch milliseconds
 */
public record ExtendVisibilityResult(long requestId, boolean success, long newDeadlineMs) {
}

