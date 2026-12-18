package com.valxel.worker.webhooks;

import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Map;
import org.apache.hc.client5.http.classic.methods.HttpPost;
import org.apache.hc.client5.http.config.ConnectionConfig;
import org.apache.hc.client5.http.config.RequestConfig;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.impl.classic.HttpClients;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManagerBuilder;
import org.apache.hc.core5.http.ClassicHttpResponse;
import org.apache.hc.core5.http.ContentType;
import org.apache.hc.core5.http.Header;
import org.apache.hc.core5.http.io.entity.ByteArrayEntity;
import org.apache.hc.core5.util.Timeout;

/**
 * Deliveries over HTTPS. Connections are made only to the addresses {@link Destinations} returns,
 * through the client's DNS resolver, so the guard can't be raced; no redirects (a partner can't send
 * us elsewhere), no proxy from the environment, no retries here (the Deliverer schedules them), and
 * the partner's response body is never read: only its status and Retry-After.
 */
public final class HttpTransport implements Transport, AutoCloseable {

    private final CloseableHttpClient client;
    private final Destinations destinations;

    public HttpTransport(Destinations destinations, Duration connectTimeout, Duration responseTimeout) {
        this.destinations = destinations;
        this.client = HttpClients.custom()
                .setConnectionManager(PoolingHttpClientConnectionManagerBuilder.create()
                        .setDnsResolver(new org.apache.hc.client5.http.SystemDefaultDnsResolver() {
                            @Override
                            public java.net.InetAddress[] resolve(String host) throws java.net.UnknownHostException {
                                return destinations.resolve(host);
                            }
                        })
                        .setDefaultConnectionConfig(ConnectionConfig.custom()
                                .setConnectTimeout(Timeout.of(connectTimeout))
                                .setSocketTimeout(Timeout.of(responseTimeout))
                                .build())
                        .setMaxConnPerRoute(4)
                        .setMaxConnTotal(200)
                        .build())
                .setDefaultRequestConfig(RequestConfig.custom()
                        .setResponseTimeout(Timeout.of(responseTimeout))
                        .setRedirectsEnabled(false)
                        .build())
                .disableRedirectHandling()
                .disableAutomaticRetries()
                .disableCookieManagement()
                .disableAuthCaching()
                .setUserAgent("Valxel-Webhooks/1")
                .build();
    }

    @Override
    public Answer post(URI url, Map<String, String> headers, byte[] body) throws IOException {
        String host = url.getHost() == null ? "" : url.getHost();
        if (host.startsWith("[") || host.contains(":") || host.matches("[0-9.]+")) {
            destinations.resolve(host); // an address literal never reaches the DNS resolver: check it here
        }
        HttpPost post = new HttpPost(url);
        headers.forEach(post::setHeader);
        post.setEntity(new ByteArrayEntity(body, ContentType.APPLICATION_JSON));
        // The body is never read: closing without consuming it drops the connection instead of reusing it.
        try (ClassicHttpResponse response = client.executeOpen(null, post, null)) {
            return new Answer(response.getCode(), retryAfter(response.getFirstHeader("Retry-After"), Instant.now()));
        }
    }

    /** Retry-After in seconds or as an HTTP date; null when absent or unreadable. */
    static Duration retryAfter(Header header, Instant now) {
        if (header == null || header.getValue() == null) {
            return null;
        }
        String v = header.getValue().strip();
        try {
            return Duration.ofSeconds(Math.max(Long.parseLong(v), 0));
        } catch (NumberFormatException e) {
            try {
                Duration d = Duration.between(now, ZonedDateTime.parse(v, DateTimeFormatter.RFC_1123_DATE_TIME).toInstant());
                return d.isNegative() ? Duration.ZERO : d;
            } catch (RuntimeException e2) {
                return null;
            }
        }
    }

    @Override
    public void close() throws IOException {
        client.close();
    }
}
