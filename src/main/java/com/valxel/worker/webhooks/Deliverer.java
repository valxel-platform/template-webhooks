package com.valxel.worker.webhooks;

import com.valxel.worker.audit.Actor;
import com.valxel.worker.audit.AuditUnavailableException;
import com.valxel.worker.audit.Auditor;
import com.valxel.worker.flags.Flags;
import com.valxel.worker.outcomes.ProductEvents;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * Delivers what's due, a batch at a time; several replicas share the queue (skip locked). Each batch
 * is sent at once, one virtual thread per delivery, so a partner whose endpoint hangs holds up only
 * its own deliveries, for the response timeout at most.
 *
 * <p>For each delivery: the subscription must still be active and want the type (else skipped,
 * unsubscribed), and the product's flag {@code <product>.webhooks.delivery} must be on for the tenant
 * (else skipped, flag_off). Then it's signed ({@link Signer}) and POSTed ({@link Transport}). A 2xx
 * is delivered; 410 Gone fails it at once; a blocked address fails it; anything else (another status,
 * no answer) is retried after 30 s, 2 min, 10 min, 1 h, 6 h and 24 h (or the partner's Retry-After,
 * up to a day), then failed. The same {@code webhook-id} every time, so partners can drop repeats.
 *
 * <p>Data leaves the product here, so the first attempt is audited before it's sent (ids only: the
 * delivery, the subscription, the tenant); if the audit trail is down, it waits for the next poll. A
 * failure is audited too. shortcut: no circuit breaker per subscription; a dead endpoint costs one
 * timeout per due delivery, and its deliveries back off together. Add one if partners' outages pile up.
 */
@Component
public class Deliverer {

    private static final Logger log = LoggerFactory.getLogger(Deliverer.class);
    static final List<Duration> BACKOFF = List.of(Duration.ofSeconds(30), Duration.ofMinutes(2), Duration.ofMinutes(10),
            Duration.ofHours(1), Duration.ofHours(6), Duration.ofHours(24));
    static final Duration MAX_RETRY_AFTER = Duration.ofHours(24);

    record Due(String id, String messageId, String subscriptionId, String tenant, String type, String product,
            String data, Instant createdAt, int attempts, String url, int secretVersion, boolean wanted) {}

    /** What happened to one delivery, applied after the batch is sent. */
    record Outcome(Due due, String status, String reason, Integer httpStatus, Instant nextAt, boolean attempted) {}

    private final JdbcClient jdbc;
    private final TransactionTemplate tx;
    private final Transport transport;
    private final Signer signer;
    private final Flags flags;
    private final ObjectMapper mapper;
    private final Auditor auditor;
    private final Actor self;
    private final int batch;
    private final Duration retention;

    public Deliverer(JdbcClient jdbc, PlatformTransactionManager transactions, Transport transport, Signer signer,
            Flags flags, ObjectMapper mapper, Auditor auditor,
            @Value("${spring.application.name}") String service,
            @Value("${app.webhooks.batch:50}") int batch,
            @Value("${app.webhooks.retention:P30D}") Duration retention) {
        this.jdbc = jdbc;
        this.tx = new TransactionTemplate(transactions);
        this.transport = transport;
        this.signer = signer;
        this.flags = flags;
        this.mapper = mapper;
        this.auditor = auditor;
        this.self = Actor.service(service);
        this.batch = batch;
        this.retention = retention;
    }

    /** The product's flag for delivering webhooks: on in dev and staging, off in production until released. */
    public static String deliveryFlag(String product) {
        return product + ".webhooks.delivery";
    }

    @Scheduled(initialDelayString = "${app.webhooks.poll:PT5S}", fixedDelayString = "${app.webhooks.poll:PT5S}")
    public void tick() {
        while (deliverDue(Instant.now()) == batch) {
            // a full batch: there may be more due now
        }
    }

    /** Delivers one batch of what's due at {@code now}; returns how many it took. */
    public int deliverDue(Instant now) {
        Integer taken = tx.execute(status -> {
            List<Due> due = jdbc.sql("""
                            select d.id, d.message_id, d.subscription_id, s.tenant, m.type, m.product, m.data::text as data,
                                   m.created_at, d.attempts, s.url, s.secret_version,
                                   (s.active and (m.type = any(s.events) or '*' = any(s.events))) as wanted
                            from webhook_deliveries d
                            join webhook_subscriptions s on s.id = d.subscription_id
                            join webhook_messages m on m.id = d.message_id
                            where d.status = 'pending' and d.next_at <= :now
                            order by d.next_at
                            limit :batch
                            for update of d skip locked""")
                    .param("now", Timestamp.from(now)).param("batch", batch)
                    .query((rs, i) -> new Due(rs.getString("id"), rs.getString("message_id"),
                            rs.getString("subscription_id"), rs.getString("tenant"), rs.getString("type"),
                            rs.getString("product"), rs.getString("data"), rs.getTimestamp("created_at").toInstant(),
                            rs.getInt("attempts"), rs.getString("url"), rs.getInt("secret_version"),
                            rs.getBoolean("wanted")))
                    .list();
            List<Future<Outcome>> sending = new ArrayList<>();
            try (ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor()) {
                for (Due d : due) {
                    Outcome decided = decide(d, now);
                    if (decided != null) {
                        sending.add(CompletableFuture.completedFuture(decided));
                    } else {
                        sending.add(threads.submit(() -> send(d, now)));
                    }
                }
            }
            for (Future<Outcome> f : sending) {
                try {
                    record(f.get(), now);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("interrupted while delivering", e);
                } catch (java.util.concurrent.ExecutionException e) {
                    log.error("a delivery's outcome couldn't be worked out", e.getCause());
                }
            }
            return due.size();
        });
        return taken == null ? 0 : taken;
    }

    /** Skipped, held or failed before sending; null when it should be sent now. */
    private Outcome decide(Due d, Instant now) {
        if (!d.wanted()) {
            return new Outcome(d, "skipped", "unsubscribed", null, null, false);
        }
        if (!flags.enabled(deliveryFlag(d.product()), d.tenant())) {
            return new Outcome(d, "skipped", "flag_off", null, null, false);
        }
        if (d.attempts() == 0) {
            try {
                audit(d, "success", "", Map.of());
            } catch (AuditUnavailableException e) {
                log.warn("delivery {} held: the audit trail is unavailable", d.id());
                return new Outcome(d, "pending", null, null, now.plusSeconds(30), false);
            }
        }
        return null;
    }

    Outcome send(Due d, Instant now) {
        long timestamp = now.getEpochSecond();
        byte[] body;
        try {
            ObjectNode payload = mapper.createObjectNode();
            payload.put("type", d.type());
            payload.put("timestamp", d.createdAt().toString());
            payload.set("data", mapper.readTree(d.data()));
            body = mapper.writeValueAsBytes(payload);
        } catch (RuntimeException e) {
            return new Outcome(d, "failed", "payload", null, null, false);
        }
        Map<String, String> headers = new LinkedHashMap<>();
        headers.put("webhook-id", d.messageId());
        headers.put("webhook-timestamp", String.valueOf(timestamp));
        headers.put("webhook-signature", Signer.signature(signer.secret(d.subscriptionId(), d.secretVersion()),
                d.messageId(), timestamp, body));
        try {
            Transport.Answer answer = transport.post(URI.create(d.url()), headers, body);
            int code = answer.status();
            if (code >= 200 && code < 300) {
                return new Outcome(d, "delivered", null, code, null, true);
            }
            if (code == 410) {
                return new Outcome(d, "failed", "gone", code, null, true);
            }
            return retry(d, code, answer.retryAfter(), now);
        } catch (Destinations.BlockedAddressException e) {
            return new Outcome(d, "failed", "blocked_address", null, null, true);
        } catch (IOException | RuntimeException e) {
            if (blocked(e)) {
                return new Outcome(d, "failed", "blocked_address", null, null, true);
            }
            log.warn("delivery {} attempt {}: no answer ({})", d.id(), d.attempts() + 1, e.getClass().getSimpleName());
            return retry(d, null, null, now);
        }
    }

    private static boolean blocked(Throwable e) {
        for (Throwable t = e; t != null; t = t.getCause()) {
            if (t instanceof Destinations.BlockedAddressException) {
                return true;
            }
        }
        return false;
    }

    private Outcome retry(Due d, Integer code, Duration retryAfter, Instant now) {
        int attempt = d.attempts(); // the attempt just made, counted from 0
        if (attempt >= BACKOFF.size()) {
            return new Outcome(d, "failed", "attempts", code, null, true);
        }
        Duration wait = retryAfter == null ? BACKOFF.get(attempt)
                : retryAfter.compareTo(MAX_RETRY_AFTER) > 0 ? MAX_RETRY_AFTER : retryAfter;
        return new Outcome(d, "pending", null, code, now.plus(wait), true);
    }

    private void record(Outcome o, Instant now) {
        Due d = o.due();
        int attempts = d.attempts() + (o.attempted() ? 1 : 0);
        jdbc.sql("""
                        update webhook_deliveries set status = :status, reason = :reason, attempts = :attempts,
                            last_status = coalesce(:code, last_status), next_at = coalesce(:next, next_at),
                            finished_at = case when :status = 'pending' then null else cast(:now as timestamptz) end
                        where id = :id""")
                .param("status", o.status()).param("reason", o.reason()).param("attempts", attempts)
                .param("code", o.httpStatus()).param("next", o.nextAt() == null ? null : Timestamp.from(o.nextAt()))
                .param("now", Timestamp.from(now)).param("id", d.id())
                .update();
        switch (o.status()) {
            case "delivered" -> ProductEvents.record("webhook_delivered", Map.of());
            case "skipped" -> ProductEvents.record("webhook_skipped", Map.of("reason", o.reason()));
            case "failed" -> {
                ProductEvents.record("webhook_failed", Map.of("reason", o.reason()));
                try {
                    audit(d, "failure", o.reason(), Map.of("attempts", attempts));
                } catch (AuditUnavailableException e) {
                    log.warn("delivery {} failed; its audit record is held", d.id());
                }
            }
            default -> {
                if (o.attempted()) {
                    ProductEvents.record("webhook_retried", Map.of());
                }
            }
        }
    }

    /** What left, to whom: the delivery, its subscription and tenant, by id; never the URL or the data. */
    private void audit(Due d, String outcome, String reason, Map<String, ?> details) {
        Map<String, Object> detail = new LinkedHashMap<>(details);
        detail.put("subscription", d.subscriptionId());
        detail.put("tenant", d.tenant());
        detail.put("type", d.type());
        auditor.record("webhook.deliver", self, "webhook_delivery", List.of(d.id()), outcome, reason, "", detail);
    }

    /** Forgets finished deliveries after app.webhooks.retention, and messages none still needs. */
    @Scheduled(initialDelayString = "PT5M", fixedDelayString = "PT1H")
    public int prune() {
        Timestamp cutoff = Timestamp.from(Instant.now().minus(retention));
        int n = jdbc.sql("delete from webhook_deliveries where status <> 'pending' and finished_at < :cutoff")
                .param("cutoff", cutoff).update();
        jdbc.sql("delete from webhook_messages m where created_at < :cutoff "
                        + "and not exists (select 1 from webhook_deliveries d where d.message_id = m.id)")
                .param("cutoff", cutoff).update();
        return n;
    }
}
