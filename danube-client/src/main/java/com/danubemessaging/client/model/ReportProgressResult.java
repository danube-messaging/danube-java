package com.danubemessaging.client.model;

/**
 * Response from {@code reportProgress} for an in-flight task message.
 *
 * @param requestId broker request ID
 * @param accepted  whether the checkpoint and optional lease extension were accepted
 */
public record ReportProgressResult(long requestId, boolean accepted) {
}

