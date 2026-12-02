package io.kestra.plugin.influxdb;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import com.influxdb.client.InfluxDBClient;
import com.influxdb.client.InfluxDBClientFactory;
import com.influxdb.client.InfluxDBClientOptions;
import com.influxdb.exceptions.InfluxException;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import lombok.*;
import lombok.experimental.SuperBuilder;
import okhttp3.Credentials;
import okhttp3.OkHttpClient;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
public class InfluxDBConnection {
    @Schema(
        title = "InfluxDB server URL",
        description = "The URL of the InfluxDB server"
    )
    @NotNull
    protected Property<@NotEmpty String> url;

    @Schema(
        title = "InfluxDB token",
        description = "The authentication token for InfluxDB"
    )
    @NotNull
    @PluginProperty(secret = true)
    protected Property<@NotEmpty String> token;

    @Schema(
        title = "Connection timeout.",
        description = "Connection establishment timeout (ISO-8601 duration, e.g. `PT10S`). Default is 10 seconds."
    )
    @Builder.Default
    @PluginProperty(group = "execution")
    protected Property<Duration> connectTimeout = Property.ofValue(Duration.ofSeconds(10));

    @Schema(
        title = "Read timeout.",
        description = "Maximum time to wait for response bytes (including initial response) (ISO-8601 duration, e.g. `PT10S`). Default is 10 seconds."
    )
    @Builder.Default
    @PluginProperty(group = "execution")
    protected Property<Duration> readTimeout = Property.ofValue(Duration.ofSeconds(10));

    @Schema(
        title = "Proxy configuration",
        description = """
            Route requests to InfluxDB through a proxy. Set `type: HTTP` (or `SOCKS`) together with `address` and `port`; \
            the default type `DIRECT` is rejected when an address is set. \
            For an HTTP proxy, `username` and `password` are sent as Basic `Proxy-Authorization`; \
            take the password from `{{ secret('PROXY_PASSWORD') }}`. SOCKS authentication is not supported."""
    )
    @PluginProperty(group = "connection")
    @ToString.Exclude
    protected ProxyConfiguration proxy;

    protected InfluxDBClient client(RunContext runContext) throws IllegalVariableEvaluationException {
        String renderedUrl = runContext.render(url).as(String.class).orElseThrow();
        String renderedToken = runContext.render(token).as(String.class).orElseThrow();
        Duration rConnectTimeout = runContext.render(connectTimeout).as(Duration.class).orElse(Duration.ofSeconds(10));
        Duration rReadTimeout = runContext.render(readTimeout).as(Duration.class).orElse(Duration.ofSeconds(10));

        OkHttpClient.Builder okHttpClient = new OkHttpClient.Builder();
        okHttpClient.connectTimeout(rConnectTimeout.toMillis(), TimeUnit.MILLISECONDS);
        okHttpClient.readTimeout(rReadTimeout.toMillis(), TimeUnit.MILLISECONDS);

        configureProxy(runContext, okHttpClient);

        InfluxDBClientOptions options = InfluxDBClientOptions.builder()
            .url(renderedUrl)
            .authenticateToken(renderedToken.toCharArray())
            .okHttpClient(okHttpClient)
            .build();

        return InfluxDBClientFactory.create(options);
    }

    void configureProxy(RunContext runContext, OkHttpClient.Builder okHttpClient) throws IllegalVariableEvaluationException {
        if (proxy == null) {
            return;
        }

        var rAddress = runContext.render(proxy.getAddress()).as(String.class).filter(a -> !a.isBlank()).orElse(null);
        var rType = runContext.render(proxy.getType()).as(Proxy.Type.class).orElse(Proxy.Type.DIRECT);
        var rPort = runContext.render(proxy.getPort()).as(Integer.class).orElse(null);
        var rUsername = runContext.render(proxy.getUsername()).as(String.class).orElse(null);

        if (rAddress == null) {
            if (rType != Proxy.Type.DIRECT || rPort != null || rUsername != null) {
                throw new IllegalArgumentException("connection.proxy.address is required when connection.proxy.type, port or username is set: refusing to connect directly");
            }
            return;
        }

        if (rType == Proxy.Type.DIRECT) {
            throw new IllegalArgumentException("connection.proxy.type must be HTTP or SOCKS when connection.proxy.address is set");
        }
        if (rPort == null) {
            throw new IllegalArgumentException("connection.proxy.port is required when connection.proxy.address is set");
        }
        if (rUsername != null && rType == Proxy.Type.SOCKS) {
            throw new IllegalArgumentException("connection.proxy.username is not supported with a SOCKS proxy: use type HTTP for an authenticated proxy");
        }

        okHttpClient.proxy(new Proxy(rType, InetSocketAddress.createUnresolved(rAddress, rPort)));

        if (rUsername != null) {
            var rPassword = runContext.render(proxy.getPassword()).as(String.class).orElse("");
            var credentials = Credentials.basic(rUsername, rPassword);

            // Plain HTTP authenticates up front; HTTPS must never carry proxy credentials to the InfluxDB server
            okHttpClient.addNetworkInterceptor(chain -> {
                var request = chain.request();
                var builder = request.newBuilder();
                if (request.isHttps()) {
                    builder.removeHeader("Proxy-Authorization");
                } else {
                    builder.header("Proxy-Authorization", credentials);
                }
                return chain.proceed(builder.build());
            });

            // Only the CONNECT tunnel handshake needs a challenge response; returning null on a retry stops the loop on wrong credentials
            okHttpClient.proxyAuthenticator((route, response) -> {
                var request = response.request();
                if (!"CONNECT".equals(request.method()) || request.header("Proxy-Authorization") != null) {
                    return null;
                }
                return request.newBuilder().header("Proxy-Authorization", credentials).build();
            });
        }
    }

    RuntimeException translate(RuntimeException e) {
        if (isProxyRejection(e, Collections.newSetFromMap(new IdentityHashMap<>()))) {
            var hint = proxy != null
                ? "check connection.proxy.username and connection.proxy.password"
                : "the proxy is not configured on the task (for example a JVM or system proxy): set connection.proxy or fix that proxy";
            return new IllegalStateException("Proxy authentication failed (HTTP 407): " + hint, e);
        }
        return e;
    }

    // OkHttp attaches the CONNECT failure as a suppressed exception when the proxy host resolves to several addresses
    private boolean isProxyRejection(Throwable t, Set<Throwable> seen) {
        if (t == null || !seen.add(t)) {
            return false;
        }
        var proxyRejected = t instanceof InfluxException influx && (influx.status() == 407 || String.valueOf(influx.getMessage()).contains("HTTP_PROXY_AUTH (407)"));
        var tunnelRejected = proxy != null && t instanceof IOException && "Failed to authenticate with proxy".equals(t.getMessage());
        if (proxyRejected || tunnelRejected || isProxyRejection(t.getCause(), seen)) {
            return true;
        }
        return Arrays.stream(t.getSuppressed()).anyMatch(suppressed -> isProxyRejection(suppressed, seen));
    }
}
