package com.valxel.worker.webhooks;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.net.InetAddress;
import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import org.apache.hc.core5.http.message.BasicHeader;
import org.junit.jupiter.api.Test;

class HttpTransportTest {

    @Test
    void neverConnectsToANameThatResolvesInsideTheNetwork() throws Exception {
        Destinations rebinding = new Destinations(host -> new InetAddress[] {InetAddress.getByName("10.0.0.7")});
        try (HttpTransport t = new HttpTransport(rebinding, Duration.ofSeconds(1), Duration.ofSeconds(1))) {
            assertThatThrownBy(() -> t.post(URI.create("https://partner.example/in"), Map.of(), new byte[0]))
                    .matches(HttpTransportTest::blocked, "refused as a blocked address");
        }
    }

    @Test
    void neverConnectsToAnInternalAddressWrittenAsALiteral() throws Exception {
        try (HttpTransport t = new HttpTransport(Destinations.system(), Duration.ofSeconds(1), Duration.ofSeconds(1))) {
            assertThatThrownBy(() -> t.post(URI.create("https://127.0.0.1:1/in"), Map.of(), new byte[0]))
                    .isInstanceOf(Destinations.BlockedAddressException.class);
        }
    }

    static boolean blocked(Throwable e) {
        for (Throwable t = e; t != null; t = t.getCause()) {
            if (t instanceof Destinations.BlockedAddressException) {
                return true;
            }
        }
        return false;
    }

    @Test
    void readsRetryAfterInSecondsOrAsADate() {
        Instant now = Instant.parse("2026-01-01T00:00:00Z");
        assertThat(HttpTransport.retryAfter(null, now)).isNull();
        assertThat(HttpTransport.retryAfter(new BasicHeader("Retry-After", "120"), now)).isEqualTo(Duration.ofMinutes(2));
        assertThat(HttpTransport.retryAfter(new BasicHeader("Retry-After", "-5"), now)).isEqualTo(Duration.ZERO);
        assertThat(HttpTransport.retryAfter(new BasicHeader("Retry-After", "Thu, 01 Jan 2026 00:01:00 GMT"), now))
                .isEqualTo(Duration.ofMinutes(1));
        assertThat(HttpTransport.retryAfter(new BasicHeader("Retry-After", "Wed, 31 Dec 2025 23:00:00 GMT"), now))
                .isEqualTo(Duration.ZERO);
        assertThat(HttpTransport.retryAfter(new BasicHeader("Retry-After", "soon"), now)).isNull();
    }
}
