package io.kestra.plugin.temporal;

import io.grpc.ConnectivityState;
import io.grpc.HttpConnectProxiedSocketAddress;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.netty.handler.proxy.ProxyConnectException;
import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.Task;
import io.kestra.core.runners.RunContext;
import io.swagger.v3.oas.annotations.media.Schema;
import io.temporal.api.workflowservice.v1.GetSystemInfoRequest;
import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowClientOptions;
import io.temporal.serviceclient.SimpleSslContextBuilder;
import io.temporal.serviceclient.WorkflowServiceStubs;
import io.temporal.serviceclient.WorkflowServiceStubsOptions;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.ToString;
import lombok.experimental.SuperBuilder;

import jakarta.annotation.Nullable;
import jakarta.validation.constraints.NotNull;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509TrustManager;
import java.io.ByteArrayInputStream;
import java.net.ConnectException;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.security.KeyStore;
import java.security.cert.CertificateFactory;
import java.time.Duration;
import java.util.concurrent.TimeUnit;

/**
 * Shared connection and auth configuration for all Temporal tasks.
 *
 * Two auth modes are supported:
 * - API key (Bearer token): used with Temporal Cloud; requires TLS.
 * - mTLS: client certificate and key PEM contents, with optional CA cert.
 *
 * If neither mode is configured, a plaintext connection is used (suitable
 * for local dev servers).
 */
@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
public abstract class AbstractTemporalTask extends Task {

    // Well above a normal round trip, below the SDK's 10 s default so a silent proxy fails with a clear message.
    private static final Duration PROBE_TIMEOUT = Duration.ofSeconds(5);

    @Schema(
        title = "Temporal server endpoint",
        description = """
            Host and port of the Temporal frontend service in `host:port` format.
            For Temporal Cloud, use the gRPC endpoint for your namespace,
            e.g. `<namespace>.tmprl.cloud:7233`.
            """
    )
    @NotNull
    @PluginProperty(group = "connection")
    private Property<String> endpoint;

    @Schema(
        title = "Temporal namespace",
        description = "Defaults to `default`. For Temporal Cloud, typically `<namespace>.<accountId>`."
    )
    @PluginProperty(group = "connection")
    private Property<String> namespace;

    @Schema(
        title = "API key for Bearer token authentication",
        description = """
            Used with Temporal Cloud. Sent as `Authorization: Bearer <apiKey>` on every
            gRPC call; TLS is enabled automatically when this property is set.
            Mutually exclusive with mTLS properties.
            """
    )
    @ToString.Exclude
    @PluginProperty(group = "connection", secret = true)
    private Property<String> apiKey;

    @Schema(
        title = "PEM-encoded CA certificate",
        description = """
            Verifies the server certificate. Can be used alone for one-way TLS
            with a custom CA, or together with `clientCert`/`clientKey` for mTLS.
            """
    )
    @PluginProperty(group = "connection")
    private Property<String> caCert;

    @Schema(
        title = "PEM-encoded client certificate",
        description = "Used in mTLS mode. Must be provided together with `clientKey`."
    )
    @ToString.Exclude
    @PluginProperty(group = "connection", secret = true)
    private Property<String> clientCert;

    @Schema(
        title = "PEM-encoded client private key",
        description = "Used in mTLS mode. Must be provided together with `clientCert`."
    )
    @ToString.Exclude
    @PluginProperty(group = "connection", secret = true)
    private Property<String> clientKey;

    @Schema(
        title = "HTTP proxy used to reach the Temporal endpoint",
        description = """
            Routes the gRPC connection through an HTTP proxy using the CONNECT method.
            Only `type: HTTP` is supported (the default type, `DIRECT`, and `SOCKS` are rejected);
            `address` and `port` are required, `username` and `password` are optional but must be set together.
            A `proxy` block with any field set but no `address` is rejected rather than ignored.
            TLS, mTLS and `apiKey` authentication are applied inside the tunnel, so they keep working.
            When set, this proxy takes precedence over the JVM `https.proxyHost` / `https.proxyPort` settings.
            """
    )
    @ToString.Exclude
    @PluginProperty(group = "connection")
    private ProxyConfiguration proxy;

    /**
     * Opens a connection to Temporal. Use in a try-with-resources block;
     * {@link TemporalConnection#close()} shuts down the underlying gRPC channel.
     */
    protected TemporalConnection connect(RunContext runContext) throws Exception {
        return new TemporalConnection(buildClient(runContext));
    }

    private WorkflowClient buildClient(RunContext runContext) throws Exception {
        var rEndpoint   = runContext.render(endpoint).as(String.class)
            .orElseThrow(() -> new IllegalArgumentException("endpoint is required"));
        var rNamespace  = runContext.render(namespace).as(String.class).orElse("default");
        var rApiKey     = runContext.render(apiKey).as(String.class).orElse(null);
        var rCaCert     = runContext.render(caCert).as(String.class).orElse(null);
        var rClientCert = runContext.render(clientCert).as(String.class).orElse(null);
        var rClientKey  = runContext.render(clientKey).as(String.class).orElse(null);

        validateAuthConfig(rApiKey, rClientCert, rClientKey);
        var rProxy = renderProxy(runContext);

        var stubsOptions = buildStubsOptions(rEndpoint, rApiKey, rCaCert, rClientCert, rClientKey, rProxy);
        var stubs = WorkflowServiceStubs.newServiceStubs(stubsOptions);
        if (rProxy != null) {
            probeThroughProxy(stubs, rProxy, rEndpoint);
        }

        var clientOptions = WorkflowClientOptions.newBuilder()
            .setNamespace(rNamespace)
            .build();

        return WorkflowClient.newInstance(stubs, clientOptions);
    }

    private void validateAuthConfig(
        @Nullable String rApiKey,
        @Nullable String rClientCert,
        @Nullable String rClientKey
    ) {
        if (rApiKey != null && (rClientCert != null || rClientKey != null)) {
            throw new IllegalArgumentException(
                "apiKey and mTLS properties (clientCert/clientKey) are mutually exclusive"
            );
        }
        if ((rClientCert == null) != (rClientKey == null)) {
            throw new IllegalArgumentException(
                "clientCert and clientKey must both be provided for mTLS"
            );
        }
    }

    private ProxySettings renderProxy(RunContext runContext) throws Exception {
        if (proxy == null) {
            return null;
        }
        var rHost = runContext.render(proxy.getAddress()).as(String.class).filter(h -> !h.isBlank()).orElse(null);
        var rType = runContext.render(proxy.getType()).as(Proxy.Type.class).orElse(Proxy.Type.DIRECT);
        var rPort = runContext.render(proxy.getPort()).as(Integer.class).orElse(null);
        var rUsername = runContext.render(proxy.getUsername()).as(String.class).orElse(null);
        var rPassword = runContext.render(proxy.getPassword()).as(String.class).orElse(null);

        if (rHost == null) {
            // an empty block means no proxy; a partial one must not silently fall back to a direct connection
            if (rType != Proxy.Type.DIRECT || rPort != null || rUsername != null || rPassword != null) {
                throw new IllegalArgumentException("proxy.address is required when proxy is configured");
            }
            return null;
        }

        if (rPort == null) {
            throw new IllegalArgumentException("A proxy port is required when a proxy address is set (proxy.port)");
        }
        if (rPort < 1 || rPort > 65535) {
            throw new IllegalArgumentException("proxy.port must be between 1 and 65535 but was " + rPort);
        }
        if (rType != Proxy.Type.HTTP) {
            throw new IllegalArgumentException("Only HTTP proxies are supported for Temporal (gRPC); set proxy.type: HTTP");
        }
        if ((rUsername == null) != (rPassword == null)) {
            throw new IllegalArgumentException(
                "proxy.username and proxy.password must both be provided for proxy authentication"
            );
        }

        var address = new InetSocketAddress(rHost, rPort);
        if (address.isUnresolved()) {
            throw new IllegalArgumentException("Cannot resolve proxy host '" + rHost + "' (proxy.address)");
        }
        return new ProxySettings(address, rUsername, rPassword);
    }

    /**
     * Fails fast with a readable message when the proxy itself is the problem; any other
     * probe failure is left to the actual call so behaviour matches the no-proxy case.
     */
    private static void probeThroughProxy(WorkflowServiceStubs stubs, ProxySettings rProxy, String rEndpoint) {
        try {
            stubs.blockingStub().withDeadlineAfter(PROBE_TIMEOUT.toSeconds(), TimeUnit.SECONDS).getSystemInfo(GetSystemInfoRequest.getDefaultInstance());
        } catch (StatusRuntimeException e) {
            var failure = proxyFailure(stubs, e, rProxy, rEndpoint);
            if (failure != null) {
                stubs.shutdownNow();
                throw failure;
            }
        }
    }

    private static IllegalStateException proxyFailure(WorkflowServiceStubs stubs, StatusRuntimeException e, ProxySettings rProxy, String rEndpoint) {
        var proxyName = rProxy.address().getHostString() + ":" + rProxy.address().getPort();
        Throwable unreachable = null;
        for (var cause = e.getCause(); cause != null; cause = cause.getCause()) {
            if (cause instanceof ProxyConnectException) {
                var message = String.valueOf(cause.getMessage());
                var marker = message.lastIndexOf("status: ");
                if (marker < 0 && message.endsWith("timeout")) {
                    return proxyTimeout(proxyName, rEndpoint, e);
                }
                if (marker < 0 && message.endsWith("disconnected")) {
                    return new IllegalStateException(
                        "Proxy " + proxyName + " closed the connection before answering the CONNECT request to "
                            + rEndpoint + ". Check that the proxy address and port are correct.",
                        e
                    );
                }
                var status = marker >= 0 ? message.substring(marker + "status: ".length()).trim() : "unknown status";
                if (status.startsWith("407")) {
                    return new IllegalStateException(
                        "Proxy " + proxyName + " rejected the credentials (407 Proxy Authentication Required). "
                            + "Check proxy.username and proxy.password.",
                        e
                    );
                }
                return new IllegalStateException(
                    "Proxy " + proxyName + " refused the connection to " + rEndpoint + " (" + status + "). "
                        + "Check that the proxy allows CONNECT to this host and port.",
                    e
                );
            }
            if (unreachable == null && (cause instanceof ConnectException || cause instanceof UnknownHostException)) {
                unreachable = cause;
            }
        }
        // A READY channel means the tunnel is up and Temporal itself is slow: not a proxy problem.
        if (e.getStatus().getCode() == Status.Code.DEADLINE_EXCEEDED
            && stubs.getRawChannel().getState(false) != ConnectivityState.READY) {
            return proxyTimeout(proxyName, rEndpoint, e);
        }
        if (unreachable != null && e.getStatus().getCode() == Status.Code.UNAVAILABLE) {
            return new IllegalStateException(
                "Cannot connect to proxy " + proxyName + ": " + unreachable.getMessage() + ".",
                e
            );
        }
        return null;
    }

    private static IllegalStateException proxyTimeout(String proxyName, String rEndpoint, StatusRuntimeException e) {
        return new IllegalStateException(
            "Proxy " + proxyName + " did not answer the CONNECT request to " + rEndpoint + " within "
                + PROBE_TIMEOUT.toSeconds() + "s. Check that the proxy address and port are correct.",
            e
        );
    }

    private WorkflowServiceStubsOptions buildStubsOptions(
        String rEndpoint,
        @Nullable String rApiKey,
        @Nullable String rCaCert,
        @Nullable String rClientCert,
        @Nullable String rClientKey,
        @Nullable ProxySettings rProxy
    ) throws Exception {
        var builder = WorkflowServiceStubsOptions.newBuilder()
            .setTarget(rEndpoint);

        if (rProxy != null) {
            builder.setChannelInitializer(channel -> channel.proxyDetector(target ->
                HttpConnectProxiedSocketAddress.newBuilder()
                    .setTargetAddress((InetSocketAddress) target)
                    .setProxyAddress(rProxy.address())
                    .setUsername(rProxy.username())
                    .setPassword(rProxy.password())
                    .build()
            ));
        }

        if (rApiKey != null) {
            builder.addApiKey(() -> rApiKey);
            // API keys require TLS; use a custom CA when given, otherwise the system trust store.
            if (rCaCert != null) {
                builder.setSslContext(
                    SimpleSslContextBuilder.noKeyOrCertChain()
                        .setTrustManager(buildTrustManager(rCaCert))
                        .build()
                );
            } else {
                builder.setEnableHttps(true);
            }
        } else if (rClientCert != null) {
            var sslBuilder = SimpleSslContextBuilder.forPKCS8(
                new ByteArrayInputStream(rClientCert.getBytes(StandardCharsets.UTF_8)),
                new ByteArrayInputStream(rClientKey.getBytes(StandardCharsets.UTF_8))
            );
            if (rCaCert != null) {
                sslBuilder.setTrustManager(buildTrustManager(rCaCert));
            }
            builder.setSslContext(sslBuilder.build());
        } else if (rCaCert != null) {
            // one-way TLS: verify the server against a custom CA, no client certificate
            builder.setSslContext(
                SimpleSslContextBuilder.noKeyOrCertChain()
                    .setTrustManager(buildTrustManager(rCaCert))
                    .build()
            );
        }

        return builder.build();
    }

    /**
     * Parses a PEM-encoded X.509 CA bundle (one or more certificates) into a TrustManager.
     */
    private static X509TrustManager buildTrustManager(String caCertPem) throws Exception {
        var certFactory = CertificateFactory.getInstance("X.509");
        var certs = certFactory.generateCertificates(
            new ByteArrayInputStream(caCertPem.getBytes(StandardCharsets.UTF_8))
        );
        if (certs.isEmpty()) {
            throw new IllegalArgumentException("No X.509 certificate found in the provided CA PEM");
        }
        var keyStore = KeyStore.getInstance(KeyStore.getDefaultType());
        keyStore.load(null, null);
        var i = 0;
        for (var cert : certs) {
            keyStore.setCertificateEntry("ca-" + i++, cert);
        }
        var tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        tmf.init(keyStore);
        for (var tm : tmf.getTrustManagers()) {
            if (tm instanceof X509TrustManager x509tm) {
                return x509tm;
            }
        }
        throw new IllegalStateException("No X509TrustManager found after loading CA cert");
    }

    private record ProxySettings(InetSocketAddress address, @Nullable String username, @Nullable String password) {
        @Override
        public String toString() {
            return "ProxySettings[address=" + address + ", hasCredentials=" + (username != null) + "]";
        }
    }

    /**
     * A WorkflowClient bound to an open gRPC channel. Closing it shuts the channel down.
     */
    protected record TemporalConnection(WorkflowClient client) implements AutoCloseable {
        @Override
        public void close() {
            var stubs = client.getWorkflowServiceStubs();
            try {
                stubs.shutdown();
                // force-close the channel if it does not drain quickly,
                // otherwise channel threads accumulate on busy workers
                if (!stubs.awaitTermination(5, TimeUnit.SECONDS)) {
                    stubs.shutdownNow();
                }
            } catch (Exception ignored) {
                // best-effort shutdown
            }
        }
    }
}
