package com.danubemessaging.client.model;

import java.net.URI;

/**
 * Broker connection target resolved for a topic.
 *
 * @param connectUrl address to dial for gRPC transport (may be a proxy/service URL)
 * @param brokerUrl  owning broker URI (sent in {@code x-danube-broker-url} when {@code proxy} is true)
 * @param proxy      whether requests should be routed via proxy metadata header
 */
public record BrokerAddress(URI connectUrl, URI brokerUrl, boolean proxy) {
}

