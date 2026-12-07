package com.danubemessaging.client.internal.auth;

import com.danubemessaging.client.internal.connection.ConnectionOptions;
import io.grpc.Metadata;
import io.grpc.stub.AbstractStub;
import io.grpc.stub.MetadataUtils;
import java.net.URI;

/**
 * Handles JWT token insertion into gRPC request metadata.
 *
 * <p>With JWT-first authentication, the client uses a pre-generated JWT token
 * (from {@code danube auth token create}) that is sent as
 * {@code Authorization: Bearer <token>} on every gRPC request.
 */
public final class AuthService {
    private static final Metadata.Key<String> AUTHORIZATION = Metadata.Key.of("authorization",
            Metadata.ASCII_STRING_MARSHALLER);
    private static final Metadata.Key<String> INTERNAL_BROKER = Metadata.Key.of("x-danube-internal-broker",
            Metadata.ASCII_STRING_MARSHALLER);

    private final ConnectionOptions connectionOptions;

    public AuthService(ConnectionOptions connectionOptions) {
        this.connectionOptions = connectionOptions;
    }

    /**
     * Inserts the Bearer token header into the given metadata if a token is
     * configured (static or via supplier).
     */
    public void insertTokenIfNeeded(Metadata metadata, URI address) {
        connectionOptions
                .resolveToken()
                .ifPresent(token -> metadata.put(AUTHORIZATION, "Bearer " + token));
        connectionOptions
                .internalBroker()
                .filter(broker -> !broker.isBlank())
                .ifPresent(broker -> metadata.put(INTERNAL_BROKER, broker));
    }

    /**
     * Returns the stub with auth headers attached if a token is configured.
     */
    public <T extends AbstractStub<T>> T attachAuthIfNeeded(T stub, URI address) {
        Metadata metadata = new Metadata();
        insertTokenIfNeeded(metadata, address);
        return stub.withInterceptors(MetadataUtils.newAttachHeadersInterceptor(metadata));
    }
}
