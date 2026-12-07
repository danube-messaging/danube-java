package com.danubemessaging.client;

import com.danubemessaging.client.errors.DanubeClientException;
import com.danubemessaging.client.internal.auth.AuthService;
import com.danubemessaging.client.internal.connection.ConnectionManager;
import com.danubemessaging.client.internal.connection.ConnectionOptions;
import com.danubemessaging.client.internal.health.HealthCheckService;
import com.danubemessaging.client.internal.lookup.LookupService;
import com.danubemessaging.client.internal.retry.RetryManager;
import java.net.URI;
import java.nio.file.Path;
import java.util.Optional;
import java.util.concurrent.Executors;
import java.util.function.Supplier;

/**
 * Builder for {@link DanubeClient}.
 *
 * <p>Obtain an instance via {@link DanubeClient#builder()}. Example:
 * <pre>{@code
 * DanubeClient client = DanubeClient.builder()
 *         .serviceUrl("http://127.0.0.1:6650")
 *         .build();
 * }</pre>
 */
public final class DanubeClientBuilder {
    private String serviceUrl;
    private boolean useTls;
    private Path caCertPath;
    private Path clientCertPath;
    private Path clientKeyPath;
    private String token;
    private Supplier<String> tokenSupplier;
    private String internalBroker;

    DanubeClientBuilder() {
    }

    /**
     * Sets the broker service URL. Required.
     *
     * @param serviceUrl broker address, e.g. {@code http://127.0.0.1:6650}
     */
    public DanubeClientBuilder serviceUrl(String serviceUrl) {
        this.serviceUrl = serviceUrl;
        return this;
    }

    /**
     * Enables TLS using a custom CA certificate (PEM format).
     * Use {@code https://} in the service URL when TLS is enabled.
     *
     * @param caCertPath path to the CA certificate file
     */
    public DanubeClientBuilder withTls(Path caCertPath) {
        this.useTls = true;
        this.caCertPath = caCertPath;
        return this;
    }

    /**
     * Enables mutual TLS (mTLS) with a client certificate and private key.
     *
     * @param caCertPath    path to the CA certificate file
     * @param clientCertPath path to the client certificate file
     * @param clientKeyPath  path to the client private key file
     */
    public DanubeClientBuilder withMutualTls(Path caCertPath, Path clientCertPath, Path clientKeyPath) {
        this.useTls = true;
        this.caCertPath = caCertPath;
        this.clientCertPath = clientCertPath;
        this.clientKeyPath = clientKeyPath;
        return this;
    }

    /**
     * Sets the authentication token (JWT) for the client.
     *
     * <p>Use {@code danube auth token create} to generate a token.
     * Automatically enables TLS. If no TLS config has been set via
     * {@link #withTls} or {@link #withMutualTls}, a default TLS config using
     * system root certificates is applied.
     *
     * <p>For tokens that expire, consider {@link #withTokenSupplier} instead,
     * which allows runtime token refresh.
     *
     * @param token the JWT token
     */
    public DanubeClientBuilder withToken(String token) {
        this.token = token;
        this.useTls = true;
        return this;
    }

    /**
     * Sets a dynamic token supplier for the client.
     *
     * <p>The supplier is called on <b>every gRPC request</b> to obtain the
     * current token, enabling runtime token refresh without restarting the
     * client. Useful for:
     * <ul>
     *   <li>File-based tokens updated by infrastructure (K8s projected volumes)</li>
     *   <li>Environment-based tokens</li>
     *   <li>Custom refresh logic</li>
     * </ul>
     *
     * <p>Automatically enables TLS (same as {@link #withToken}).
     *
     * @param supplier a function that returns the current JWT token
     */
    public DanubeClientBuilder withTokenSupplier(Supplier<String> supplier) {
        this.tokenSupplier = supplier;
        this.useTls = true;
        return this;
    }

    /**
     * Sets the internal broker identity sent on gRPC requests via {@code x-danube-internal-broker}.
     *
     * @param brokerName internal broker identifier
     */
    public DanubeClientBuilder withInternalBroker(String brokerName) {
        this.internalBroker = brokerName;
        return this;
    }

    public DanubeClient build() {
        URI uri = parseServiceUri(serviceUrl);
        ConnectionOptions options = new ConnectionOptions(
                useTls,
                Optional.ofNullable(caCertPath),
                Optional.ofNullable(clientCertPath),
                Optional.ofNullable(clientKeyPath),
                Optional.ofNullable(token),
                Optional.ofNullable(tokenSupplier),
                Optional.ofNullable(internalBroker));

        ConnectionManager connectionManager = new ConnectionManager(options);
        AuthService authService = new AuthService(options);

        LookupService lookupService = new LookupService(connectionManager, authService);
        RetryManager retryManager = new RetryManager(0, 0, 0);
        HealthCheckService healthCheckService = new HealthCheckService(connectionManager, authService);

        return new DanubeClient(
                uri,
                connectionManager,
                authService,
                lookupService,
                retryManager,
                healthCheckService,
                Executors.newVirtualThreadPerTaskExecutor());
    }

    private static URI parseServiceUri(String raw) {
        if (raw == null || raw.isBlank()) {
            throw new DanubeClientException("serviceUrl is required");
        }

        String normalized = raw.contains("://") ? raw : "http://" + raw;
        URI uri = URI.create(normalized);

        if (uri.getHost() == null) {
            throw new DanubeClientException("Invalid serviceUrl, host is required: " + raw);
        }

        return uri;
    }
}
