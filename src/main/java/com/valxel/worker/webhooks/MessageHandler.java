package com.valxel.worker.webhooks;

import com.valxel.worker.events.Event;
import com.valxel.worker.events.EventHandler;
import com.valxel.worker.events.InvalidEventException;
import com.valxel.worker.events.Position;
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * valxel.webhooks.message.v1: {id, tenant, type, data}. Something the product tells its partners: a
 * service publishes it on purpose (only what's meant to leave the product does). It's queued once
 * for each of the tenant's active subscriptions to its type, and {@link Deliverer} sends it; with
 * none, nothing is kept. {@code data} is an object of at most 64 KiB, sent as it is: no personal
 * data a partner isn't entitled to.
 */
@Component
public class MessageHandler implements EventHandler {

    public static final String TYPE = "valxel.webhooks.message.v1";
    static final int MAX_DATA = 64 * 1024;

    private final JdbcClient jdbc;
    private final ObjectMapper mapper;

    public MessageHandler(JdbcClient jdbc, ObjectMapper mapper) {
        this.jdbc = jdbc;
        this.mapper = mapper;
    }

    @Override
    public String type() {
        return TYPE;
    }

    @Override
    public void apply(Event event, Position at) {
        String id = SubscriptionSavedHandler.id(event, "id");
        String tenant = SubscriptionSavedHandler.id(event, "tenant");
        String type = event.dataText("type");
        if (!SubscriptionSavedHandler.EVENT_TYPE.matcher(type).matches()) {
            throw new InvalidEventException(TYPE + " needs data.type as an event type");
        }
        JsonNode data = event.data().path("data");
        if (!data.isObject()) {
            throw new InvalidEventException(TYPE + " needs data.data to be an object");
        }
        String json = mapper.writeValueAsString(data);
        if (json.getBytes(StandardCharsets.UTF_8).length > MAX_DATA) {
            throw new InvalidEventException(TYPE + " needs data.data of at most 64 KiB");
        }
        List<String> subscriptions = jdbc.sql("""
                        select id from webhook_subscriptions
                        where tenant = :tenant and active and (:type = any(events) or '*' = any(events))""")
                .param("tenant", tenant).param("type", type)
                .query(String.class).list();
        if (subscriptions.isEmpty()) {
            return;
        }
        String product = event.source() == null ? "" : event.source().split("/", 2)[0];
        jdbc.sql("""
                        insert into webhook_messages (id, tenant, type, product, data)
                        values (:id, :tenant, :type, :product, cast(:data as jsonb))
                        on conflict (id) do nothing""")
                .param("id", id).param("tenant", tenant).param("type", type)
                .param("product", product.isBlank() ? "example" : product).param("data", json)
                .update();
        for (String s : subscriptions) {
            jdbc.sql("""
                            insert into webhook_deliveries (id, message_id, subscription_id)
                            values (:id, :message, :subscription) on conflict (id) do nothing""")
                    .param("id", id + ":" + s).param("message", id).param("subscription", s)
                    .update();
        }
    }
}
