package com.valxel.worker.webhooks;

import com.valxel.worker.audit.Actor;
import com.valxel.worker.audit.Auditor;
import com.valxel.worker.events.Event;
import com.valxel.worker.events.EventHandler;
import com.valxel.worker.events.InvalidEventException;
import com.valxel.worker.events.Position;
import com.valxel.worker.outcomes.ProductEvents;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.regex.Pattern;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;

/**
 * valxel.webhooks.subscription.saved.v1: {id, tenant, url, events, active, secret_version, saved_by}.
 * A partner's subscription, as the person who saved it (a partner's admin through the product's API)
 * left it; the newest change wins. {@code events} lists event types (or {@code "*"}); {@code
 * secret_version} picks the signing secret ({@link Signer}), so saving it with the next version
 * rotates it. To stop deliveries, save it with {@code active: false}: it's never deleted.
 *
 * <p>The URL must be https to a public host ({@link Destinations#parse}); one that isn't is a broken
 * contract (the product's API should have refused it). Each change is audited as the person who
 * saved it, by subscription id; never the URL.
 */
@Component
public class SubscriptionSavedHandler implements EventHandler {

    public static final String TYPE = "valxel.webhooks.subscription.saved.v1";
    static final Pattern ID = Pattern.compile("[A-Za-z0-9][A-Za-z0-9._:-]{0,127}");
    static final Pattern EVENT_TYPE = Pattern.compile("[a-z][a-z0-9_.-]{0,127}");
    static final int MAX_EVENTS = 50;

    private final JdbcClient jdbc;
    private final Auditor auditor;

    public SubscriptionSavedHandler(JdbcClient jdbc, Auditor auditor) {
        this.jdbc = jdbc;
        this.auditor = auditor;
    }

    @Override
    public String type() {
        return TYPE;
    }

    @Override
    public void apply(Event event, Position at) {
        String id = id(event, "id");
        String tenant = id(event, "tenant");
        String savedBy = event.dataText("saved_by");
        String url;
        try {
            url = Destinations.parse(event.dataText("url")).toString();
        } catch (IllegalArgumentException e) {
            throw new InvalidEventException(TYPE + " needs data.url: " + e.getMessage());
        }
        JsonNode version = event.data().path("secret_version");
        if (!version.isMissingNode() && !(version.isIntegralNumber() && version.canConvertToInt() && version.asInt() >= 1)) {
            throw new InvalidEventException(TYPE + " needs data.secret_version as a whole number from 1");
        }
        boolean active = event.data().path("active").asBoolean(true);
        int updated = jdbc.sql("""
                        insert into webhook_subscriptions
                            (id, tenant, url, events, active, secret_version, source_partition, source_offset)
                        values (:id, :tenant, :url, :events, :active, :version, :partition, :offset)
                        on conflict (id) do update set
                            url = excluded.url, events = excluded.events, active = excluded.active,
                            secret_version = excluded.secret_version, source_partition = excluded.source_partition,
                            source_offset = excluded.source_offset, updated_at = now()
                        where webhook_subscriptions.tenant = excluded.tenant
                          and webhook_subscriptions.source_offset < excluded.source_offset""")
                .param("id", id).param("tenant", tenant).param("url", url).param("events", events(event))
                .param("active", active).param("version", version.isMissingNode() ? 1 : version.asInt())
                .param("partition", at.partition()).param("offset", at.offset())
                .update();
        if (updated == 0) {
            String owner = jdbc.sql("select tenant from webhook_subscriptions where id = :id").param("id", id)
                    .query(String.class).single();
            if (!owner.equals(tenant)) {
                throw new InvalidEventException(TYPE + ": a subscription never moves to another tenant");
            }
            return; // an older change, or a replay: the newest already stands
        }
        auditor.record("webhook.subscription.save", Actor.user(savedBy), "webhook_subscription", List.of(id),
                "success", "", "", Map.of("tenant", tenant, "active", active));
        ProductEvents.record("webhook_subscription_saved", Map.of("active", String.valueOf(active)));
    }

    static String id(Event event, String field) {
        String v = event.dataText(field);
        if (!ID.matcher(v).matches()) {
            throw new InvalidEventException(TYPE + " needs data." + field + " as an id");
        }
        return v;
    }

    static String[] events(Event event) {
        JsonNode v = event.data().path("events");
        if (!v.isArray() || v.isEmpty() || v.size() > MAX_EVENTS) {
            throw new InvalidEventException(TYPE + " needs data.events: 1 to " + MAX_EVENTS + " event types, or \"*\"");
        }
        TreeSet<String> out = new TreeSet<>();
        for (JsonNode e : v) {
            if (!e.isString() || !(e.asString().equals("*") || EVENT_TYPE.matcher(e.asString()).matches())) {
                throw new InvalidEventException(TYPE + " needs each of data.events as an event type, or \"*\"");
            }
            out.add(e.asString());
        }
        return out.toArray(String[]::new);
    }
}
