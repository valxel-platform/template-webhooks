package com.valxel.worker.webhooks;

import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.Map;

/** How a delivery leaves: {@link HttpTransport} in the platform, a fake in tests. */
@FunctionalInterface
public interface Transport {

    /** The partner's answer: its status, and how long it asked us to wait (Retry-After), if it did. */
    record Answer(int status, Duration retryAfter) {}

    /** POSTs the body; an IOException is no answer (a timeout, a refused connection, a blocked address). */
    Answer post(URI url, Map<String, String> headers, byte[] body) throws IOException;
}
