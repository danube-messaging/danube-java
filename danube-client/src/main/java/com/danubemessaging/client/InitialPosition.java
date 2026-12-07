package com.danubemessaging.client;

import danube.DanubeApi;

/**
 * Where a new subscription starts reading messages.
 *
 * <p>Used only when the subscription is created; an existing subscription keeps its
 * current position regardless of what a new consumer requests.
 */
public enum InitialPosition {
    /** Only messages published after the subscription is created (default). */
    LATEST,
    /** Oldest message still retained by the topic (reliable topics only). */
    EARLIEST;

    public DanubeApi.ConsumerRequest.InitialPosition toProto() {
        return switch (this) {
            case LATEST -> DanubeApi.ConsumerRequest.InitialPosition.Latest;
            case EARLIEST -> DanubeApi.ConsumerRequest.InitialPosition.Earliest;
        };
    }
}

