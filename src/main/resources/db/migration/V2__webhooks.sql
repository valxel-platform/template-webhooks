-- Partners' subscriptions, from valxel.webhooks.subscription.saved.v1. source_* is the Kafka position of
-- the last applied change; an older one never overwrites a newer one. A subscription is never deleted:
-- it's deactivated, so its deliveries' history keeps its id.
create table webhook_subscriptions (
    id               text        primary key,
    tenant           text        not null,
    url              text        not null,
    events           text[]      not null,          -- event types, or '*' for all
    active           boolean     not null,
    secret_version   integer     not null,          -- the signing secret is derived from it (Signer)
    source_partition integer     not null,
    source_offset    bigint      not null,
    updated_at       timestamptz not null default now()
);
create index webhook_subscriptions_tenant on webhook_subscriptions (tenant) where active;

-- Messages for partners, from valxel.webhooks.message.v1: one row however many subscriptions get it.
create table webhook_messages (
    id         text        primary key,
    tenant     text        not null,
    type       text        not null,
    product    text        not null,                -- whose flag decides delivery (<product>.webhooks.delivery)
    data       jsonb       not null,
    created_at timestamptz not null default now()
);

-- One delivery per message and subscription: pending until Deliverer delivers, skips or fails it.
-- Finished deliveries (and messages no pending one needs) are deleted after app.webhooks.retention.
create table webhook_deliveries (
    id              text        primary key,           -- <message id>:<subscription id>
    message_id      text        not null references webhook_messages (id) on delete cascade,
    subscription_id text        not null references webhook_subscriptions (id),
    status          text        not null default 'pending' check (status in ('pending', 'delivered', 'skipped', 'failed')),
    reason          text,                               -- a code: unsubscribed, flag_off, blocked_address, gone, attempts
    attempts        integer     not null default 0,
    next_at         timestamptz not null default now(),
    last_status     integer,                            -- the partner's last HTTP status, if it answered
    created_at      timestamptz not null default now(),
    finished_at     timestamptz
);
create index webhook_deliveries_due on webhook_deliveries (next_at) where status = 'pending';
create index webhook_deliveries_finished on webhook_deliveries (finished_at) where status <> 'pending';

-- What the product's service shows a partner (read-only login): each delivery's outcome, no payload.
create view webhook_delivery_log as
select d.id as delivery_id, d.subscription_id, s.tenant, d.message_id, m.type, d.status, d.reason, d.attempts,
       d.last_status, d.created_at, d.finished_at
from webhook_deliveries d
join webhook_subscriptions s on s.id = d.subscription_id
join webhook_messages m on m.id = d.message_id;
