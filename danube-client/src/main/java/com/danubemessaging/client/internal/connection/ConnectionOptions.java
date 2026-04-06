package com.danubemessaging.client.internal.connection;

import java.nio.file.Path;
import java.util.Optional;
import java.util.function.Supplier;

/**
 * Connection settings used when opening gRPC channels.
 *
 * @param useTls         whether to use TLS for the connection
 * @param caCertPath     optional path to the CA certificate file (PEM)
 * @param clientCertPath optional path to the client certificate file (mTLS)
 * @param clientKeyPath  optional path to the client private key file (mTLS)
 * @param token          optional static JWT token for authentication
 * @param tokenSupplier  optional dynamic token supplier called per-request
 */
public record ConnectionOptions(
        boolean useTls,
        Optional<Path> caCertPath,
        Optional<Path> clientCertPath,
        Optional<Path> clientKeyPath,
        Optional<String> token,
        Optional<Supplier<String>> tokenSupplier) {

    public static ConnectionOptions plainText() {
        return new ConnectionOptions(
                false,
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty());
    }

    public boolean isMutualTls() {
        return clientCertPath.isPresent() && clientKeyPath.isPresent();
    }

    /**
     * Resolves the current token. If a supplier is set, calls it to get a
     * fresh token (enabling runtime rotation). Otherwise falls back to the
     * static token.
     *
     * @return the resolved token, or empty if no authentication is configured
     */
    public Optional<String> resolveToken() {
        if (tokenSupplier.isPresent()) {
            String supplied = tokenSupplier.get().get();
            if (supplied != null && !supplied.isBlank()) {
                return Optional.of(supplied);
            }
        }
        return token.filter(t -> !t.isBlank());
    }
}
