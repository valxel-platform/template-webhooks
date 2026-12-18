# Working on this repo

Built from the Valxel template for outbound webhooks (Java 21, Spring Kafka, Postgres). README.md
explains the design; this file is what to know before changing it.

## Commands

```bash
./gradlew test        # unit and integration tests; needs Docker for Postgres and Kafka
./gradlew check
```

Run them before you call a change done.

## Where a change goes

| To change | Edit |
| --- | --- |
| What a subscription or message carries | `webhooks/SubscriptionSavedHandler.java`, `webhooks/MessageHandler.java` |
| Retries, what's delivered, skipped or failed | `webhooks/Deliverer.java` |
| Which addresses may be reached | `webhooks/Destinations.java` (tested in `DestinationsTest`) |
| Signing | `webhooks/Signer.java` |
| The store, the delivery log | a new migration in `src/main/resources/db/migration/` (never edit an applied one) |
| What the image is checked against | `conformance.yaml` |

## Conventions

- Never connect anywhere `Destinations` hasn't checked: no second HTTP client, no redirects, no proxy.
  Never add a way to allow private addresses, even for tests: tests use a fake `Transport`.
- Never store, log or send a subscription's secret: it's derived (`Signer`).
- No URL, payload or partner response in logs, spans, events, error reports or the audit trail: ids only.
- Applying an event is idempotent; an older subscription change never overwrites a newer one.
- Data leaves only after its audit record is written.
- New behaviour goes behind its flag (`Flags.enabled`); delivery is behind `<product>.webhooks.delivery`.

## Don't edit

- `src/test/java/com/valxel/worker/probe/` and `src/test/resources/db/migration/V900__probes.sql`: the
  test-only handler the platform's own tests drive.
- Platform packages (`audit`, `events`, `flags`, `outcomes`, `observability`): change them in the template,
  not per product.
- `.github/workflows/security.yml` and `.github/scripts/`: managed by the platform.
