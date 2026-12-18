package com.valxel.worker.webhooks;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.valxel.worker.audit.AuditUnavailableException;
import com.valxel.worker.audit.Auditor;
import com.valxel.worker.events.Event;
import com.valxel.worker.events.InvalidEventException;
import com.valxel.worker.events.Position;
import com.valxel.worker.flags.Flags;
import com.valxel.worker.outcomes.ProductEvents;
import java.net.ConnectException;
import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import tools.jackson.databind.ObjectMapper;

/** Subscriptions, fan-out and delivery against real Postgres (Testcontainers; needs Docker). */
@SpringBootTest(properties = {"app.webhooks.signing-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
        "app.webhooks.poll=PT1H"})
@Testcontainers
class WebhooksIntegrationTest {

    @Container
    @ServiceConnection
    static final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:16-alpine");

    @Container
    @ServiceConnection
    static final KafkaContainer kafka = new KafkaContainer("apache/kafka:4.1.0");

    @Autowired JdbcClient jdbc;
    @Autowired ObjectMapper mapper;
    @Autowired SubscriptionSavedHandler subscriptions;
    @Autowired MessageHandler messages;
    @Autowired Deliverer deliverer;
    @Autowired Signer signer;
    @MockitoBean Flags flags;
    @MockitoBean Auditor auditor;
    @MockitoBean Transport transport;

    record Sent(URI url, Map<String, String> headers, byte[] body) {}

    private final List<Sent> sent = new ArrayList<>();
    private long offset;
    private Instant now;

    @BeforeEach
    void clean() throws Exception {
        // Deliveries are due from the database's clock when they're queued: start after it, once the
        // context is up (whole seconds, so times compare exactly with Postgres). The first retry is 30 s away.
        now = Instant.now().plusSeconds(5).truncatedTo(ChronoUnit.SECONDS);
        jdbc.sql("truncate webhook_deliveries, webhook_messages, webhook_subscriptions, applied_events").update();
        reset(transport, auditor);
        sent.clear();
        when(flags.enabled(anyString(), anyString())).thenReturn(true);
        answer(200);
    }

    // doAnswer, not when(...): re-stubbing with when() calls the previous stub once.
    private void answer(int status) throws Exception {
        doAnswer(i -> {
            sent.add(new Sent(i.getArgument(0), i.getArgument(1), i.getArgument(2)));
            return new Transport.Answer(status, null);
        }).when(transport).post(any(), any(), any());
    }

    private Event event(String type, String data) {
        return Event.parse("""
                {"specversion":"1.0","id":"e-%d","source":"shop/orders-api","type":"%s","data":%s}"""
                .formatted(++offset, type, data), mapper);
    }

    private void subscribe(String id, String tenant, String events, String extra) {
        subscriptions.apply(event(SubscriptionSavedHandler.TYPE, """
                {"id":"%s","tenant":"%s","url":"https://hooks.partner.example/%s","events":%s,"saved_by":"u-1"%s}"""
                .formatted(id, tenant, id, events, extra)), new Position("t", 0, ++offset));
    }

    private void message(String id, String type) {
        messages.apply(event(MessageHandler.TYPE, """
                {"id":"%s","tenant":"acme","type":"%s","data":{"order":"o-1"}}""".formatted(id, type)),
                new Position("t", 0, ++offset));
    }

    private Map<String, Object> delivery(String id) {
        return jdbc.sql("select status, reason, attempts, last_status from webhook_deliveries where id = :id")
                .param("id", id).query().singleRow();
    }

    @Test
    void aMessageGoesSignedToEachOfTheTenantsMatchingSubscriptions() {
        ProductEvents events = ProductEvents.counting();
        subscribe("sub-1", "acme", "[\"order.shipped\"]", "");
        subscribe("sub-2", "acme", "[\"*\"]", "");
        subscribe("sub-3", "acme", "[\"invoice.paid\"]", "");
        subscribe("sub-4", "globex", "[\"order.shipped\"]", "");
        subscribe("sub-5", "acme", "[\"order.shipped\"]", ",\"active\":false");
        message("m-1", "order.shipped");
        message("m-1", "order.shipped"); // a replay: queued once

        assertThat(deliverer.deliverDue(now)).isEqualTo(2);
        assertThat(sent).extracting(s -> s.url().getPath()).containsExactlyInAnyOrder("/sub-1", "/sub-2");
        Sent one = sent.stream().filter(s -> s.url().getPath().equals("/sub-1")).findFirst().orElseThrow();
        assertThat(one.headers()).containsEntry("webhook-id", "m-1").containsEntry("webhook-timestamp", "" + now.getEpochSecond());
        assertThat(one.headers().get("webhook-signature")).isEqualTo(
                Signer.signature(signer.secret("sub-1", 1), "m-1", now.getEpochSecond(), one.body()));
        assertThat(new String(one.body())).contains("\"type\":\"order.shipped\"").contains("\"data\":{\"order\":\"o-1\"}");
        assertThat(delivery("m-1:sub-1")).containsEntry("status", "delivered").containsEntry("attempts", 1)
                .containsEntry("last_status", 200);
        verify(auditor).record(eq("webhook.deliver"), any(), eq("webhook_delivery"), eq(List.of("m-1:sub-1")),
                eq("success"), eq(""), eq(""), eq(Map.of("subscription", "sub-1", "tenant", "acme", "type", "order.shipped")));
        assertThat(String.join("", events.drain())).contains("\"webhook_delivered\":2");
        assertThat(deliverer.deliverDue(now)).isZero();
    }

    @Test
    void aPartnerThatDoesntAnswerIsRetriedWithBackoffThenFailed() throws Exception {
        subscribe("sub-1", "acme", "[\"*\"]", "");
        message("m-1", "order.shipped");
        answer(500);
        assertThat(deliverer.deliverDue(now)).isEqualTo(1);
        assertThat(delivery("m-1:sub-1")).containsEntry("status", "pending").containsEntry("attempts", 1);
        assertThat(deliverer.deliverDue(now.plusSeconds(29))).isZero(); // not due yet
        for (Duration wait : Deliverer.BACKOFF) {
            now = now.plus(wait);
            assertThat(deliverer.deliverDue(now)).isEqualTo(1);
        }
        assertThat(delivery("m-1:sub-1")).containsEntry("status", "failed").containsEntry("reason", "attempts")
                .containsEntry("attempts", 7).containsEntry("last_status", 500);
        assertThat(sent).hasSize(7).extracting(s -> s.headers().get("webhook-id")).containsOnly("m-1");
        verify(auditor, times(1)).record(eq("webhook.deliver"), any(), any(), any(), eq("success"), any(), any(), any());
        verify(auditor).record(eq("webhook.deliver"), any(), any(), any(), eq("failure"), eq("attempts"), any(), any());
    }

    @Test
    void aPartnersRetryAfterIsHonouredUpToADayAndGoneStopsAtOnce() throws Exception {
        subscribe("sub-1", "acme", "[\"*\"]", "");
        message("m-1", "order.shipped");
        message("m-2", "order.shipped");
        doReturn(new Transport.Answer(429, Duration.ofDays(3))).when(transport).post(any(), any(), any());
        deliverer.deliverDue(now);
        assertThat(jdbc.sql("select min(next_at) from webhook_deliveries").query(java.sql.Timestamp.class).single()
                .toInstant()).isEqualTo(now.plus(Duration.ofDays(1)));
        doReturn(new Transport.Answer(410, null)).when(transport).post(any(), any(), any());
        deliverer.deliverDue(now.plus(Duration.ofDays(1)));
        assertThat(delivery("m-1:sub-1")).containsEntry("status", "failed").containsEntry("reason", "gone");
    }

    @Test
    void anAddressInsideTheNetworkFailsAtOnceAndNoAnswerIsRetried() throws Exception {
        subscribe("sub-1", "acme", "[\"*\"]", "");
        message("m-1", "order.shipped");
        message("m-2", "order.shipped");
        doAnswer(i -> {
            Map<String, String> headers = i.getArgument(1);
            throw "m-1".equals(headers.get("webhook-id")) ? new Destinations.BlockedAddressException("x")
                    : new ConnectException("refused");
        }).when(transport).post(any(), any(), any());
        deliverer.deliverDue(now);
        assertThat(delivery("m-1:sub-1")).containsEntry("status", "failed").containsEntry("reason", "blocked_address");
        assertThat(delivery("m-2:sub-1")).containsEntry("status", "pending").containsEntry("attempts", 1);
    }

    @Test
    void nothingLeavesWithTheFlagOffOrOnceUnsubscribed() {
        ProductEvents events = ProductEvents.counting();
        subscribe("sub-1", "acme", "[\"*\"]", "");
        message("m-1", "order.shipped");
        when(flags.enabled(Deliverer.deliveryFlag("shop"), "acme")).thenReturn(false);
        deliverer.deliverDue(now);
        assertThat(delivery("m-1:sub-1")).containsEntry("status", "skipped").containsEntry("reason", "flag_off");
        when(flags.enabled(anyString(), anyString())).thenReturn(true);
        message("m-2", "order.shipped");
        subscribe("sub-1", "acme", "[\"*\"]", ",\"active\":false");
        deliverer.deliverDue(now);
        assertThat(delivery("m-2:sub-1")).containsEntry("status", "skipped").containsEntry("reason", "unsubscribed");
        assertThat(sent).isEmpty();
        assertThat(String.join("", events.drain())).contains("\"webhook_skipped\":2");
    }

    @Test
    void withTheAuditTrailDownNothingIsSent() {
        subscribe("sub-1", "acme", "[\"*\"]", "");
        message("m-1", "order.shipped");
        doThrow(new AuditUnavailableException("down", null)).when(auditor)
                .record(eq("webhook.deliver"), any(), any(), any(), any(), any(), any(), any());
        deliverer.deliverDue(now);
        assertThat(sent).isEmpty();
        assertThat(delivery("m-1:sub-1")).containsEntry("status", "pending").containsEntry("attempts", 0);
    }

    @Test
    void theNewestChangeToASubscriptionWinsAndItNeverChangesTenant() {
        subscriptions.apply(event(SubscriptionSavedHandler.TYPE, """
                {"id":"sub-1","tenant":"acme","url":"https://new.partner.example/in","events":["*"],"saved_by":"u-1",
                 "secret_version":2}"""), new Position("t", 0, 50));
        subscriptions.apply(event(SubscriptionSavedHandler.TYPE, """
                {"id":"sub-1","tenant":"acme","url":"https://old.partner.example/in","events":["*"],"saved_by":"u-1"}"""),
                new Position("t", 0, 40)); // older: ignored
        assertThat(jdbc.sql("select url || ' ' || secret_version from webhook_subscriptions").query(String.class).single())
                .isEqualTo("https://new.partner.example/in 2");
        verify(auditor, times(1)).record(eq("webhook.subscription.save"), any(), any(), eq(List.of("sub-1")), any(), any(),
                any(), any());
        assertThatThrownBy(() -> subscriptions.apply(event(SubscriptionSavedHandler.TYPE, """
                {"id":"sub-1","tenant":"globex","url":"https://x.example/in","events":["*"],"saved_by":"u-2"}"""),
                new Position("t", 0, 30))).isInstanceOf(InvalidEventException.class);
    }

    @Test
    void aBrokenContractGoesToDeadLetters() {
        for (String bad : new String[] {"\"http://partner.example/in\"", "\"https://10.0.0.1/in\"", "\"https://localhost/\""}) {
            assertThatThrownBy(() -> subscriptions.apply(event(SubscriptionSavedHandler.TYPE, """
                    {"id":"sub-1","tenant":"acme","url":%s,"events":["*"],"saved_by":"u-1"}""".formatted(bad)),
                    new Position("t", 0, 1))).as(bad).isInstanceOf(InvalidEventException.class);
        }
        assertThatThrownBy(() -> subscribe("sub-1", "acme", "[]", "")).isInstanceOf(InvalidEventException.class);
        assertThatThrownBy(() -> subscribe("sub-1", "acme", "[\"Order Shipped\"]", "")).isInstanceOf(InvalidEventException.class);
        assertThatThrownBy(() -> subscribe("sub-1", "acme", "[\"*\"]", ",\"secret_version\":0"))
                .isInstanceOf(InvalidEventException.class);
        subscribe("sub-1", "acme", "[\"*\"]", "");
        assertThatThrownBy(() -> messages.apply(event(MessageHandler.TYPE,
                "{\"id\":\"m-1\",\"tenant\":\"acme\",\"type\":\"order.shipped\",\"data\":\"x\"}"), new Position("t", 0, 1)))
                .isInstanceOf(InvalidEventException.class);
        assertThatThrownBy(() -> messages.apply(event(MessageHandler.TYPE,
                "{\"id\":\"m-1\",\"tenant\":\"acme\",\"type\":\"order.shipped\",\"data\":{\"x\":\"" + "y".repeat(70_000)
                        + "\"}}"), new Position("t", 0, 1))).isInstanceOf(InvalidEventException.class);
        assertThat(jdbc.sql("select count(*) from webhook_messages").query(Long.class).single()).isZero();
    }

    @Test
    void aMessageNobodySubscribesToIsntKeptAndFinishedOnesAreForgotten() throws Exception {
        message("m-0", "order.shipped");
        assertThat(jdbc.sql("select count(*) from webhook_messages").query(Long.class).single()).isZero();
        subscribe("sub-1", "acme", "[\"*\"]", "");
        message("m-1", "order.shipped");
        deliverer.deliverDue(now);
        jdbc.sql("update webhook_deliveries set finished_at = now() - interval '31 days'").update();
        jdbc.sql("update webhook_messages set created_at = now() - interval '31 days'").update();
        assertThat(deliverer.prune()).isEqualTo(1);
        assertThat(jdbc.sql("select count(*) from webhook_messages").query(Long.class).single()).isZero();
        verify(transport, never()).post(eq(URI.create("https://hooks.partner.example/nobody")), any(), any());
    }
}
