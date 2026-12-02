package io.kestra.plugin.temporal;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLServerSocket;
import javax.net.ssl.SSLSocket;
import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Loopback TLS terminator for tests: accepts TLS (ALPN {@code h2}) with a self-signed
 * certificate for 127.0.0.1 and forwards the decrypted bytes to a plaintext upstream,
 * so a client can talk TLS to the in-process Temporal test server.
 */
public final class TestTlsTerminator implements Closeable {

    private static final char[] STORE_PASSWORD = "changeit".toCharArray();

    private final SSLServerSocket serverSocket;
    private final int upstreamPort;
    private final String caCertPem;
    private final AtomicInteger handshakes = new AtomicInteger();

    private TestTlsTerminator(int upstreamPort) throws Exception {
        this.upstreamPort = upstreamPort;

        var dir = Files.createTempDirectory("temporal-tls-test");
        var keyStorePath = dir.resolve("server.p12");
        keytool("-genkeypair", "-alias", "server", "-keyalg", "RSA", "-keysize", "2048",
            "-dname", "CN=127.0.0.1", "-ext", "san=ip:127.0.0.1", "-validity", "1",
            "-storetype", "PKCS12", "-keystore", keyStorePath.toString(), "-storepass", new String(STORE_PASSWORD));
        var certPath = dir.resolve("server.pem");
        keytool("-exportcert", "-rfc", "-alias", "server", "-keystore", keyStorePath.toString(),
            "-storepass", new String(STORE_PASSWORD), "-file", certPath.toString());
        this.caCertPem = Files.readString(certPath);

        var keyStore = KeyStore.getInstance("PKCS12");
        try (var in = Files.newInputStream(keyStorePath)) {
            keyStore.load(in, STORE_PASSWORD);
        }
        var kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        kmf.init(keyStore, STORE_PASSWORD);
        var sslContext = SSLContext.getInstance("TLS");
        sslContext.init(kmf.getKeyManagers(), null, null);

        this.serverSocket = (SSLServerSocket) sslContext.getServerSocketFactory()
            .createServerSocket(0, 50, InetAddress.getLoopbackAddress());
        var params = serverSocket.getSSLParameters();
        params.setApplicationProtocols(new String[]{"h2"});
        serverSocket.setSSLParameters(params);

        var acceptor = new Thread(this::acceptLoop, "test-tls-terminator");
        acceptor.setDaemon(true);
        acceptor.start();
    }

    public static TestTlsTerminator inFrontOf(int upstreamPort) throws Exception {
        return new TestTlsTerminator(upstreamPort);
    }

    public String getTarget() {
        return "127.0.0.1:" + serverSocket.getLocalPort();
    }

    /** PEM of the self-signed server certificate, to use as {@code caCert}. */
    public String caCertPem() {
        return caCertPem;
    }

    public int handshakes() {
        return handshakes.get();
    }

    @Override
    public void close() throws IOException {
        serverSocket.close();
    }

    private void acceptLoop() {
        while (!serverSocket.isClosed()) {
            try {
                var client = (SSLSocket) serverSocket.accept();
                var handler = new Thread(() -> handle(client));
                handler.setDaemon(true);
                handler.start();
            } catch (IOException e) {
                return;
            }
        }
    }

    private void handle(SSLSocket client) {
        try {
            client.startHandshake();
            handshakes.incrementAndGet();
            var upstream = new Socket(InetAddress.getLoopbackAddress(), upstreamPort);
            pipe(client.getInputStream(), upstream.getOutputStream());
            pipe(upstream.getInputStream(), client.getOutputStream());
        } catch (IOException ignored) {
            // a failed handshake or the client going away ends this connection
        }
    }

    private static void keytool(String... args) throws Exception {
        var command = new String[args.length + 1];
        command[0] = Path.of(System.getProperty("java.home"), "bin", "keytool").toString();
        System.arraycopy(args, 0, command, 1, args.length);
        var process = new ProcessBuilder(command).redirectErrorStream(true).start();
        var output = new String(process.getInputStream().readAllBytes());
        if (!process.waitFor(30, TimeUnit.SECONDS) || process.exitValue() != 0) {
            throw new IllegalStateException("keytool failed: " + output);
        }
    }

    private static void pipe(InputStream in, OutputStream out) {
        var thread = new Thread(() -> {
            try {
                in.transferTo(out);
            } catch (IOException ignored) {
                // connection closed
            } finally {
                try {
                    out.close();
                } catch (IOException ignored) {
                    // already closed
                }
            }
        });
        thread.setDaemon(true);
        thread.start();
    }
}
