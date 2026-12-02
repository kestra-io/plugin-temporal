package io.kestra.plugin.temporal;

import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Loopback HTTP CONNECT proxy for tests. Answers 407 until the expected Basic credentials
 * arrive (or a fixed refusal status when configured), then tunnels bytes both ways.
 */
public final class TestConnectProxy implements Closeable {

    private final ServerSocket serverSocket;
    private final String expectedAuthorization;
    private final Integer refusalStatus;
    private final boolean silent;
    private final boolean closing;
    private final List<String> connectLines = new CopyOnWriteArrayList<>();
    private final AtomicInteger authenticatedConnects = new AtomicInteger();
    private final AtomicInteger firstTunnelledByte = new AtomicInteger(-1);

    private TestConnectProxy(String expectedAuthorization, Integer refusalStatus, boolean silent, boolean closing) throws IOException {
        this.silent = silent;
        this.closing = closing;
        this.expectedAuthorization = expectedAuthorization;
        this.refusalStatus = refusalStatus;
        this.serverSocket = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
        var acceptor = new Thread(this::acceptLoop, "test-connect-proxy");
        acceptor.setDaemon(true);
        acceptor.start();
    }

    public static TestConnectProxy requiringCredentials(String username, String password) throws IOException {
        var token = Base64.getEncoder().encodeToString((username + ":" + password).getBytes(StandardCharsets.UTF_8));
        return new TestConnectProxy("Basic " + token, null, false, false);
    }

    public static TestConnectProxy refusingWith(int status) throws IOException {
        return new TestConnectProxy(null, status, false, false);
    }

    public static TestConnectProxy neverAnswering() throws IOException {
        return new TestConnectProxy(null, null, true, false);
    }

    public static TestConnectProxy closingAfterConnect() throws IOException {
        return new TestConnectProxy(null, null, false, true);
    }

    public int port() {
        return serverSocket.getLocalPort();
    }

    public List<String> connectLines() {
        return connectLines;
    }

    public int authenticatedConnects() {
        return authenticatedConnects.get();
    }

    /** First byte the client sent inside the first tunnel, or -1 if none yet. */
    public int firstTunnelledByte() {
        return firstTunnelledByte.get();
    }

    @Override
    public void close() throws IOException {
        serverSocket.close();
    }

    private void acceptLoop() {
        while (!serverSocket.isClosed()) {
            try {
                var client = serverSocket.accept();
                var handler = new Thread(() -> handle(client));
                handler.setDaemon(true);
                handler.start();
            } catch (IOException e) {
                return;
            }
        }
    }

    private void handle(Socket client) {
        try {
            var in = client.getInputStream();
            var out = client.getOutputStream();
            var lines = readHeaders(in).split("\r\n");
            connectLines.add(lines[0]);

            if (closing) {
                client.close();
                return;
            }
            if (silent) {
                Thread.sleep(60_000);
                return;
            }

            if (refusalStatus != null) {
                reject(client, out, refusalStatus + " Forbidden", "");
                return;
            }
            var authorization = "";
            for (var line : lines) {
                if (line.regionMatches(true, 0, "Proxy-Authorization:", 0, 20)) {
                    authorization = line.substring(20).trim();
                }
            }
            if (!expectedAuthorization.equals(authorization)) {
                reject(client, out, "407 Proxy Authentication Required", "Proxy-Authenticate: Basic realm=\"test\"\r\n");
                return;
            }
            authenticatedConnects.incrementAndGet();

            var target = lines[0].split(" ")[1];
            var separator = target.lastIndexOf(':');
            var upstream = new Socket(target.substring(0, separator), Integer.parseInt(target.substring(separator + 1)));
            out.write("HTTP/1.1 200 Connection established\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
            out.flush();
            var first = in.read();
            if (first == -1) {
                upstream.close();
                return;
            }
            firstTunnelledByte.compareAndSet(-1, first);
            upstream.getOutputStream().write(first);
            pipe(in, upstream.getOutputStream());
            pipe(upstream.getInputStream(), out);
        } catch (IOException | InterruptedException ignored) {
            // the client side going away is expected when a test ends
        }
    }

    private static String readHeaders(InputStream in) throws IOException {
        var headers = new StringBuilder();
        int read;
        while ((read = in.read()) != -1) {
            headers.append((char) read);
            if (headers.length() >= 4 && headers.substring(headers.length() - 4).equals("\r\n\r\n")) {
                break;
            }
        }
        return headers.toString();
    }

    private static void reject(Socket client, OutputStream out, String status, String extraHeaders) throws IOException {
        out.write(("HTTP/1.1 " + status + "\r\n" + extraHeaders + "Content-Length: 0\r\n\r\n")
            .getBytes(StandardCharsets.US_ASCII));
        out.flush();
        client.close();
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
