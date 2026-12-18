# template-webhooks

The Valxel template for **outbound webhooks**: the product tells its partners what happened, at URLs
they choose, signed so they can trust it. An event worker (Java 21, Spring Kafka, Postgres).

```
partner's admin ─▶ product API ─▶ subscription.saved ─┐
                                                      ├─▶ worker ─▶ queue ─▶ signed POST ─▶ partner's URL
product service ─────────────────▶ message ───────────┘                 (retries, SSRF guard)
```

For a vendor *the product* uses (it calls us, or we call it at a known address), use
template-integration instead: its hosts are reviewed and allowlisted at design time. Here partners
register URLs at runtime, so every connection is checked instead.

## Events it reads

| Type | Data | Effect |
| --- | --- | --- |
| `valxel.webhooks.subscription.saved.v1` | `id`, `tenant`, `url` (https), `events` (types, or `"*"`), `active`, `secret_version`, `saved_by` | Saves the subscription; the newest change wins. Never deleted: deactivate it. Never moves tenant. |
| `valxel.webhooks.message.v1` | `id`, `tenant`, `type`, `data` (an object, 64 KiB at most) | Queues one delivery for each of the tenant's active subscriptions to the type. |

A service publishes a message on purpose: only what's meant for partners leaves the product.

## What it does

| Concern | How |
| --- | --- |
| Signing | [Standard Webhooks](https://www.standardwebhooks.com): `webhook-id` (the message id, the same on every retry), `webhook-timestamp`, `webhook-signature: v1,<HMAC-SHA256>`. Partners verify with any of its libraries. |
| Secrets | Each subscription's is derived from the product's key (`WEBHOOKS_SIGNING_KEY`, from the secret store) and its `secret_version`: never stored, never in an event. The product's service holds the same key to show a partner their secret once (`Signer.secret`). Rotate by saving the subscription with the next version. |
| SSRF | https only; no credentials in URLs; and every connection only to public addresses: the HTTP client's DNS resolver is the guard, so the address checked is the address connected to (`Destinations`). Private, loopback, link-local and cloud metadata, carrier-grade NAT, reserved ranges and IPv6 forms carrying IPv4 are refused. No redirects, no proxy, the response body never read. |
| Retries | 2xx delivered; 410 Gone stops; anything else retried after 30 s, 2 min, 10 min, 1 h, 6 h, 24 h (or the partner's `Retry-After`, up to a day), then failed. |
| Isolation | A batch is sent at once, one virtual thread per delivery: a hanging partner holds up only its own deliveries, for 10 s at most. |
| Flags | Delivery is behind `<product>.webhooks.delivery`, per tenant: off, deliveries are skipped (`flag_off`). |
| Audit | `webhook.subscription.save` as the person who saved it; `webhook.deliver` before the first attempt (data leaving) and on failure. Ids only: never the URL or the data. If the audit trail is down, nothing is sent. |
| Business metrics | `webhook_delivered`, `webhook_retried`, `webhook_failed` and `webhook_skipped` (by reason), `webhook_subscription_saved`. |
| Partners' view | `webhook_delivery_log`: each delivery's outcome, attempts and the partner's last status, no payload, for the product's service to show (read-only login). |
| Retention | Finished deliveries, and messages none still needs, are deleted after 30 days. |

Everything else (idempotent apply, dead letters, tracing, error reports, JSON logs, dataset counts)
works as in the event-worker template.

## Not here

- Replaying a failed delivery on a partner's request: publish the message again with a new id.
- A circuit breaker per subscription: a dead endpoint costs one timeout per due delivery.
- Pausing a subscription automatically after repeated failures: the product's service can, from the log.
