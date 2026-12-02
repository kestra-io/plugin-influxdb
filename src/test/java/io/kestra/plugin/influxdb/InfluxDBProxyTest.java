package io.kestra.plugin.influxdb;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;

import com.google.common.collect.ImmutableMap;
import com.influxdb.exceptions.InfluxException;
import com.sun.net.httpserver.HttpServer;

import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.common.FetchType;
import io.kestra.core.runners.RunContextFactory;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;
import static org.junit.jupiter.api.Assertions.assertThrows;

@KestraTest
class InfluxDBProxyTest {
    private static final String FLUX_CSV_RESPONSE = """
        #datatype,string,long,dateTime:RFC3339,double
        #group,false,false,true,false
        #default,_result,,,
        ,result,table,_time,_value
        ,_result,0,2020-01-01T00:00:00Z,1
        """;
    private static final String UNREACHABLE_URL = "http://influxdb.invalid:8086";

    @Inject
    private RunContextFactory runContextFactory;

    @Test
    void shouldAuthenticateAgainstProxy() throws Exception {
        try (var proxy = TestProxy.start("proxy-user", "proxy-pass")) {
            var output = query(proxyConfig(proxy.port(), "proxy-user", "proxy-pass")).run(runContextFactory.of(ImmutableMap.of()));

            var expected = "Basic " + Base64.getEncoder().encodeToString("proxy-user:proxy-pass".getBytes(StandardCharsets.UTF_8));
            assertThat(output.getSize(), is(1));
            assertThat(proxy.authorizations(), contains(expected));
            assertThat(proxy.requestCount(), is(1));
        }
    }

    @Test
    void shouldFailWithoutLoopWhenProxyCredentialsAreWrong() throws Exception {
        try (var proxy = TestProxy.start("proxy-user", "proxy-pass")) {
            var query = query(proxyConfig(proxy.port(), "proxy-user", "wrong"));

            var ex = assertThrows(IllegalStateException.class, () -> query.run(runContextFactory.of(ImmutableMap.of())));

            assertThat(ex.getMessage(), is("Proxy authentication failed (HTTP 407): check connection.proxy.username and connection.proxy.password"));
            assertThat(ex.getCause(), instanceOf(InfluxException.class));
            assertThat(proxy.requestCount(), is(1));
        }
    }

    @Test
    void shouldSendDirectRequestWithoutProxyAuthorizationWhenNotConfigured() throws Exception {
        try (var server = TestProxy.start("proxy-user", "proxy-pass")) {
            var query = query("http://localhost:" + server.port(), null);

            var ex = assertThrows(IllegalStateException.class, () -> query.run(runContextFactory.of(ImmutableMap.of())));

            assertThat(ex.getMessage(), containsString("not configured on the task"));
            assertThat(server.requestCount(), is(1));
            assertThat(server.authorizations(), empty());
        }
    }

    @Test
    void shouldRenderTemplatedProxyProperties() throws Exception {
        try (var proxy = TestProxy.start("proxy-user", "proxy-pass")) {
            var config = ProxyConfiguration.builder()
                .type(Property.ofValue(Proxy.Type.HTTP))
                .address(Property.ofExpression("{{ proxyHost }}"))
                .port(Property.ofExpression("{{ proxyPort }}"))
                .username(Property.ofExpression("{{ proxyUser }}"))
                .password(Property.ofExpression("{{ proxyPassword }}"))
                .build();
            var variables = Map.<String, Object> of("proxyHost", "localhost", "proxyPort", proxy.port(), "proxyUser", "proxy-user", "proxyPassword", "proxy-pass");

            var output = query(config).run(runContextFactory.of(variables));

            assertThat(output.getSize(), is(1));
            assertThat(proxy.requestCount(), is(1));
        }
    }

    @Test
    void shouldFailCleanlyWhenConnectTunnelCredentialsAreWrong() throws Exception {
        var expected = "Basic " + Base64.getEncoder().encodeToString("proxy-user:wrong".getBytes(StandardCharsets.UTF_8));
        var loopback = InetAddress.getByName("127.0.0.1");
        var connects = new AtomicInteger();
        var firstAuthorization = new CopyOnWriteArrayList<String>();
        var server = new ServerSocket(0, 50, loopback);
        var thread = Thread.ofVirtual().start(() -> {
            while (!server.isClosed()) {
                try {
                    var socket = server.accept();
                    Thread.ofVirtual().start(() -> rejectConnects(socket, connects, firstAuthorization));
                } catch (IOException e) {
                    return;
                }
            }
        });

        try {
            var config = ProxyConfiguration.builder()
                .type(Property.ofValue(Proxy.Type.HTTP))
                .address(Property.ofValue("127.0.0.1"))
                .port(Property.ofValue(server.getLocalPort()))
                .username(Property.ofValue("proxy-user"))
                .password(Property.ofValue("wrong"))
                .build();
            var query = query("https://influxdb.invalid:8086", config);

            var ex = assertThrows(IllegalStateException.class, () -> query.run(runContextFactory.of(ImmutableMap.of())));

            assertThat(ex.getMessage(), containsString("check connection.proxy.username and connection.proxy.password"));
            assertThat(connects.get(), is(1));
            assertThat(firstAuthorization.getFirst(), is(expected));
        } finally {
            server.close();
            thread.join();
        }
    }

    @Test
    void shouldTranslateTunnelFailureAttachedAsSuppressedException() {
        var connection = InfluxDBConnection.builder()
            .url(Property.ofValue(UNREACHABLE_URL))
            .token(Property.ofValue("my-token"))
            .proxy(proxyConfig(3128, "proxy-user", "wrong"))
            .build();
        var failure = new IllegalStateException("connect failed");
        var other = new IllegalStateException("other attempt");
        failure.addSuppressed(other);
        other.addSuppressed(failure);
        other.addSuppressed(new IOException("Failed to authenticate with proxy"));

        var translated = connection.translate(failure);

        assertThat(translated.getMessage(), containsString("check connection.proxy.username and connection.proxy.password"));
        assertThat(translated.getCause(), sameInstance(failure));
    }

    @Test
    void shouldLeaveUnrelatedErrorsUntranslated() {
        var withoutProxy = InfluxDBConnection.builder()
            .url(Property.ofValue(UNREACHABLE_URL))
            .token(Property.ofValue("my-token"))
            .build();
        var withProxy = InfluxDBConnection.builder()
            .url(Property.ofValue(UNREACHABLE_URL))
            .token(Property.ofValue("my-token"))
            .proxy(proxyConfig(3128, "proxy-user", "pass"))
            .build();

        var nonProxyInflux = new InfluxException("unauthorized");
        var tunnelWithoutProxyConfig = new IllegalStateException("connect failed", new IOException("Failed to authenticate with proxy"));
        var plain = new RuntimeException("boom");

        assertThat(withProxy.translate(nonProxyInflux), sameInstance(nonProxyInflux));
        assertThat(withoutProxy.translate(tunnelWithoutProxyConfig), sameInstance(tunnelWithoutProxyConfig));
        assertThat(withProxy.translate(plain), sameInstance(plain));
    }

    @Test
    void shouldRejectProxyWithoutAddress() {
        var proxy = ProxyConfiguration.builder().type(Property.ofValue(Proxy.Type.HTTP)).port(Property.ofValue(3128)).build();

        var ex = assertThrows(IllegalArgumentException.class, () -> query(proxy).run(runContextFactory.of(ImmutableMap.of())));

        assertThat(ex.getMessage(), containsString("connection.proxy.address is required"));
    }

    private static void rejectConnects(Socket socket, AtomicInteger connects, List<String> firstAuthorization) {
        try (socket) {
            var reader = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.US_ASCII));
            var out = socket.getOutputStream();
            while (reader.readLine() != null) {
                String authorization = null;
                String line;
                while ((line = reader.readLine()) != null && !line.isEmpty()) {
                    if (line.regionMatches(true, 0, "Proxy-Authorization:", 0, 20)) {
                        authorization = line.substring(20).trim();
                    }
                }
                if (connects.incrementAndGet() == 1) {
                    firstAuthorization.add(String.valueOf(authorization));
                }
                out.write("HTTP/1.1 407 Proxy Authentication Required\r\nProxy-Authenticate: Basic realm=\"test\"\r\nContent-Length: 0\r\n\r\n"
                    .getBytes(StandardCharsets.US_ASCII));
                out.flush();
            }
        } catch (IOException e) {
            // client closed the connection
        }
    }

    private static ProxyConfiguration proxyConfig(int port, String username, String password) {
        return ProxyConfiguration.builder()
            .type(Property.ofValue(Proxy.Type.HTTP))
            .address(Property.ofValue("localhost"))
            .port(Property.ofValue(port))
            .username(Property.ofValue(username))
            .password(Property.ofValue(password))
            .build();
    }

    private static FluxQuery query(ProxyConfiguration proxy) {
        return query(UNREACHABLE_URL, proxy);
    }

    private static FluxQuery query(String url, ProxyConfiguration proxy) {
        return FluxQuery.builder()
            .connection(
                InfluxDBConnection.builder()
                    .url(Property.ofValue(url))
                    .token(Property.ofValue("my-token"))
                    .proxy(proxy)
                    .build()
            )
            .org(Property.ofValue("my-org"))
            .query(Property.ofValue("from(bucket: \"test-bucket\") |> range(start: -1h) |> limit(n: 1)"))
            .fetchType(Property.ofValue(FetchType.FETCH))
            .build();
    }

    private static final class TestProxy implements AutoCloseable {
        private final HttpServer server;
        private final List<String> authorizations = new CopyOnWriteArrayList<>();
        private final List<String> requests = new CopyOnWriteArrayList<>();

        private TestProxy(HttpServer server) {
            this.server = server;
        }

        static TestProxy start(String username, String password) throws IOException {
            var expected = "Basic " + Base64.getEncoder().encodeToString((username + ":" + password).getBytes(StandardCharsets.UTF_8));
            var httpServer = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
            var proxy = new TestProxy(httpServer);
            httpServer.createContext("/", exchange -> {
                try {
                    exchange.getRequestBody().readAllBytes();
                    proxy.requests.add(exchange.getRequestURI().toString());
                    var header = exchange.getRequestHeaders().getFirst("Proxy-Authorization");
                    if (header != null) {
                        proxy.authorizations.add(header);
                    }

                    if (!expected.equals(header)) {
                        exchange.getResponseHeaders().add("Proxy-Authenticate", "Basic realm=\"test\"");
                        exchange.sendResponseHeaders(407, -1);
                        return;
                    }

                    var body = FLUX_CSV_RESPONSE.getBytes(StandardCharsets.UTF_8);
                    exchange.getResponseHeaders().add("Content-Type", "application/csv; charset=utf-8");
                    exchange.sendResponseHeaders(200, body.length);
                    exchange.getResponseBody().write(body);
                } finally {
                    exchange.close();
                }
            });
            httpServer.start();
            return proxy;
        }

        int port() {
            return server.getAddress().getPort();
        }

        List<String> authorizations() {
            return authorizations;
        }

        int requestCount() {
            return requests.size();
        }

        @Override
        public void close() {
            server.stop(0);
        }
    }
}
