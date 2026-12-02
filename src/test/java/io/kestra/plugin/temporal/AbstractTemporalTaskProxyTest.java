package io.kestra.plugin.temporal;

import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.plugin.temporal.workflow.Trigger;
import jakarta.inject.Inject;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.net.Proxy;
import java.net.ServerSocket;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;
import static org.junit.jupiter.api.Assertions.assertThrows;

@KestraTest
class AbstractTemporalTaskProxyTest {

    private static final String USERNAME = "proxy-user";
    private static final String PASSWORD = "s3cr3t-proxy-pass";
    private static final int TLS_HANDSHAKE_RECORD = 0x16;

    @Inject
    RunContextFactory runContextFactory;

    private TemporalTestServer temporalServer;
    private TestConnectProxy proxy;

    @BeforeEach
    void setUp() throws Exception {
        temporalServer = TemporalTestServer.start();
        proxy = TestConnectProxy.requiringCredentials(USERNAME, PASSWORD);
    }

    @AfterEach
    void tearDown() throws IOException {
        temporalServer.close();
        proxy.close();
    }

    @Test
    void rightCredentials_runsThroughProxy() throws Exception {
        var output = trigger(proxyConfig("127.0.0.1", proxy.port(), USERNAME, PASSWORD)).run(runContextFactory.of());

        assertThat(output.getRunId(), not(emptyString()));
        assertThat(proxy.authenticatedConnects(), is(1));
        assertThat(proxy.connectLines(), contains("CONNECT " + temporalServer.getTarget() + " HTTP/1.1"));
    }

    @Test
    void wrongCredentials_failsFastWithoutLeakingPassword() {
        var task = trigger(proxyConfig("127.0.0.1", proxy.port(), USERNAME, "wrong-" + PASSWORD));

        var ex = assertThrows(IllegalStateException.class, () -> task.run(runContextFactory.of()));

        assertThat(ex.getMessage(), allOf(
            containsString("127.0.0.1:" + proxy.port()),
            containsString("407"),
            containsString("proxy.username")
        ));
        assertThat(proxy.connectLines(), hasSize(1));
        for (Throwable cause = ex; cause != null; cause = cause.getCause()) {
            assertThat(String.valueOf(cause.getMessage()), not(containsString(PASSWORD)));
            assertThat(String.valueOf(cause.getMessage()), not(containsString(USERNAME)));
        }
    }

    @Test
    void proxyRefusesConnect_reportsRefusal() throws Exception {
        try (var refusing = TestConnectProxy.refusingWith(403)) {
            var task = trigger(proxyConfig("127.0.0.1", refusing.port(), null, null));

            var ex = assertThrows(IllegalStateException.class, () -> task.run(runContextFactory.of()));

            assertThat(ex.getMessage(), allOf(
                containsString("refused the connection to " + temporalServer.getTarget()),
                containsString("403")
            ));
        }
    }

    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    void proxyNeverAnswers_reportsTimeout() throws Exception {
        try (var silent = TestConnectProxy.neverAnswering()) {
            var task = trigger(proxyConfig("127.0.0.1", silent.port(), null, null));

            var ex = assertThrows(IllegalStateException.class, () -> task.run(runContextFactory.of()));

            assertThat(ex.getMessage(), allOf(
                containsString("127.0.0.1:" + silent.port() + " did not answer the CONNECT request"),
                containsString(temporalServer.getTarget())
            ));
        }
    }

    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    void proxyClosesConnection_reportsClosedConnection() throws Exception {
        try (var closing = TestConnectProxy.closingAfterConnect()) {
            var task = trigger(proxyConfig("127.0.0.1", closing.port(), null, null));

            var ex = assertThrows(IllegalStateException.class, () -> task.run(runContextFactory.of()));

            assertThat(ex.getMessage(), allOf(
                containsString("127.0.0.1:" + closing.port() + " closed the connection before answering"),
                containsString(temporalServer.getTarget())
            ));
        }
    }

    @Test
    void tlsWithCustomCa_runsInsideTunnel() throws Exception {
        try (var tls = TestTlsTerminator.inFrontOf(temporalServer.getPort())) {
            var task = tlsTrigger(tls, null);

            var output = task.run(runContextFactory.of());

            assertThat(output.getRunId(), not(emptyString()));
            assertThat(proxy.connectLines(), contains("CONNECT " + tls.getTarget() + " HTTP/1.1"));
            assertThat(tls.handshakes(), is(1));
            assertThat("tunnel must carry a TLS handshake record", proxy.firstTunnelledByte(), is(TLS_HANDSHAKE_RECORD));
        }
    }

    @Test
    void apiKeyOverTls_runsInsideTunnel() throws Exception {
        try (var tls = TestTlsTerminator.inFrontOf(temporalServer.getPort())) {
            var task = tlsTrigger(tls, "test-api-key");

            var output = task.run(runContextFactory.of());

            assertThat(output.getRunId(), not(emptyString()));
            assertThat(proxy.authenticatedConnects(), is(1));
            assertThat(tls.handshakes(), is(1));
            assertThat("tunnel must carry a TLS handshake record", proxy.firstTunnelledByte(), is(TLS_HANDSHAKE_RECORD));
        }
    }

    @Test
    void renderedProxyValues_runThroughProxy() throws Exception {
        var config = ProxyConfiguration.builder()
            .type(Property.ofExpression("{{ vars.proxyType }}"))
            .address(Property.ofExpression("{{ vars.proxyHost }}"))
            .port(Property.ofExpression("{{ vars.proxyPort }}"))
            .username(Property.ofExpression("{{ vars.proxyUser }}"))
            .password(Property.ofExpression("{{ vars.proxyPass }}"))
            .build();
        var runContext = runContextFactory.of(Map.of("vars", Map.of(
            "proxyType", "HTTP",
            "proxyHost", "127.0.0.1",
            "proxyPort", String.valueOf(proxy.port()),
            "proxyUser", USERNAME,
            "proxyPass", PASSWORD
        )));

        var output = trigger(config).run(runContext);

        assertThat(output.getRunId(), not(emptyString()));
        assertThat(proxy.authenticatedConnects(), is(1));
    }

    @Test
    void proxyNotListening_reportsUnreachableProxy() throws Exception {
        int closedPort;
        try (var socket = new ServerSocket(0)) {
            closedPort = socket.getLocalPort();
        }
        var task = trigger(proxyConfig("127.0.0.1", closedPort, null, null));

        var ex = assertThrows(IllegalStateException.class, () -> task.run(runContextFactory.of()));

        assertThat(ex.getMessage(), containsString("Cannot connect to proxy 127.0.0.1:" + closedPort));
    }

    @Test
    void unresolvableProxyHost_failsBeforeConnecting() {
        var task = trigger(proxyConfig("proxy.invalid", 3128, null, null));

        var ex = assertThrows(IllegalArgumentException.class, () -> task.run(runContextFactory.of()));

        assertThat(ex.getMessage(), containsString("Cannot resolve proxy host 'proxy.invalid'"));
    }

    @Test
    void noProxy_connectsDirectly() throws Exception {
        var output = trigger(null).run(runContextFactory.of());

        assertThat(output.getRunId(), not(emptyString()));
        assertThat(proxy.connectLines(), empty());
    }

    @Test
    void emptyProxyBlock_isTreatedAsNoProxy() throws Exception {
        var output = trigger(ProxyConfiguration.builder().build()).run(runContextFactory.of());

        assertThat(output.getRunId(), not(emptyString()));
        assertThat(proxy.connectLines(), empty());
    }

    @Test
    void partialProxyWithoutAddress_throwsIllegalArgument() {
        var configs = new ProxyConfiguration[]{
            ProxyConfiguration.builder().type(Property.ofValue(Proxy.Type.HTTP)).build(),
            ProxyConfiguration.builder().port(Property.ofValue(3128)).build(),
            ProxyConfiguration.builder().username(Property.ofValue(USERNAME)).password(Property.ofValue(PASSWORD)).build(),
            ProxyConfiguration.builder().address(Property.ofValue(" ")).type(Property.ofValue(Proxy.Type.HTTP)).port(Property.ofValue(3128)).build()
        };

        for (var config : configs) {
            var ex = assertThrows(IllegalArgumentException.class, () -> trigger(config).run(runContextFactory.of()));
            assertThat(ex.getMessage(), containsString("proxy.address is required"));
        }
        assertThat(proxy.connectLines(), empty());
    }

    @Test
    void missingPort_throwsIllegalArgument() {
        var config = ProxyConfiguration.builder()
            .type(Property.ofValue(Proxy.Type.HTTP))
            .address(Property.ofValue("127.0.0.1"))
            .build();

        var ex = assertThrows(IllegalArgumentException.class, () -> trigger(config).run(runContextFactory.of()));

        assertThat(ex.getMessage(), containsString("proxy port is required"));
    }

    @Test
    void outOfRangePort_throwsIllegalArgument() {
        var ex = assertThrows(
            IllegalArgumentException.class,
            () -> trigger(proxyConfig("127.0.0.1", 70000, null, null)).run(runContextFactory.of())
        );

        assertThat(ex.getMessage(), containsString("proxy.port must be between 1 and 65535"));
    }

    @Test
    void nonHttpType_throwsIllegalArgument() {
        var direct = ProxyConfiguration.builder()
            .address(Property.ofValue("127.0.0.1"))
            .port(Property.ofValue(3128))
            .build();
        var socks = ProxyConfiguration.builder()
            .type(Property.ofValue(Proxy.Type.SOCKS))
            .address(Property.ofValue("127.0.0.1"))
            .port(Property.ofValue(1080))
            .build();

        for (var config : new ProxyConfiguration[]{direct, socks}) {
            var ex = assertThrows(IllegalArgumentException.class, () -> trigger(config).run(runContextFactory.of()));
            assertThat(ex.getMessage(), containsString("set proxy.type: HTTP"));
        }
    }

    @Test
    void usernameWithoutPassword_throwsIllegalArgument() {
        var config = proxyConfig("127.0.0.1", 3128, USERNAME, null);

        var ex = assertThrows(IllegalArgumentException.class, () -> trigger(config).run(runContextFactory.of()));

        assertThat(ex.getMessage(), containsString("proxy.username and proxy.password must both be provided"));
    }

    private Trigger trigger(ProxyConfiguration proxyConfiguration) {
        return Trigger.builder()
            .id("trigger-proxy-" + UUID.randomUUID())
            .type(Trigger.class.getName())
            .endpoint(Property.ofValue(temporalServer.getTarget()))
            .workflowType(Property.ofValue("GreetingWorkflow"))
            .taskQueue(Property.ofValue("proxy-queue"))
            .proxy(proxyConfiguration)
            .build();
    }

    private Trigger tlsTrigger(TestTlsTerminator tls, String apiKey) {
        var builder = Trigger.builder()
            .id("trigger-proxy-tls-" + UUID.randomUUID())
            .type(Trigger.class.getName())
            .endpoint(Property.ofValue(tls.getTarget()))
            .caCert(Property.ofValue(tls.caCertPem()))
            .workflowType(Property.ofValue("GreetingWorkflow"))
            .taskQueue(Property.ofValue("proxy-queue"))
            .proxy(proxyConfig("127.0.0.1", proxy.port(), USERNAME, PASSWORD));
        if (apiKey != null) {
            builder.apiKey(Property.ofValue(apiKey));
        }
        return builder.build();
    }

    private static ProxyConfiguration proxyConfig(String host, int port, String username, String password) {
        var builder = ProxyConfiguration.builder()
            .type(Property.ofValue(Proxy.Type.HTTP))
            .address(Property.ofValue(host))
            .port(Property.ofValue(port));
        if (username != null) {
            builder.username(Property.ofValue(username));
        }
        if (password != null) {
            builder.password(Property.ofValue(password));
        }
        return builder.build();
    }
}
