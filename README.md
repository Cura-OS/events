<div align="center">


# events

**Typed event bus client and schema registry for CuraOS event-led architecture. Frontend BFFs and server-side consumers use this to publish/subscribe to durable events via the messaging broker. Browser bundles get typed event schemas without publish/subscribe runtime.**

Part of the CuraOS (Care Oriented Stack) platform. Typed event bus client and schema registry for CuraOS event-led architecture. Frontend BFFs and server-side consumers use this to publish/subscribe to durable events via the messaging broker. Browser bundles get typed event schemas without publish/subscribe runtime. Domain: neutral.

[![Status](https://img.shields.io/badge/status-public--alpha-informational)](#status)
[![License: BSL-1.1](https://img.shields.io/badge/license-BSL--1.1-yellow)](./LICENSE)
[![Exposure: Source available](https://img.shields.io/badge/exposure-Source--available-yellow)](#license)
[![Module: Package](https://img.shields.io/badge/module-Package-informational)](#how-it-works)

[Why](#why) · [Quick Start](#quick-start) · [Capabilities](#capabilities) · [How it Works](#how-it-works) · [Status](#status) · [Security](#security)

</div>

---

## At a Glance

| Field | Detail |
|---|---|
| Audience | Integrators and platform developers. |
| Homepage | [https://docs.curaos.abualruz.com](https://docs.curaos.abualruz.com) |
| Exposure | Source available |
| License | LicenseRef-CuraOS-BSL |
| Topics | `curaos` `package` `source-available` `integration` `self-hosted`  |

---

## Why

Typed event bus client and schema registry for CuraOS event-led architecture. Frontend BFFs and server-side consumers use this to publish/subscribe to durable events via the messaging broker. Browser bundles get typed event schemas without publish/subscribe runtime.

<!-- curaos:keep -->
<!-- /curaos:keep -->

---

## Quick Start

```bash
bun add @curaos/events
```

<!-- curaos:keep -->
<!-- /curaos:keep -->

---

## Capabilities

- createEventClient connects to broker (Kafka/NATS configurable).
- Typed schemas for ≥ 5 core domain events following .. naming (e.g. identity.user.created, tenancy.tenant.provisioned) per charter §7 versioned/stable topic naming; see ADR-0102 §"Topic / Subject Naming Convention" for canonical event-name contract.
- Zod validation on inbound events in subscription handler.
- useEventSubscription hook connects to SSE endpoint; handles reconnect.

<!-- curaos:keep -->
<!-- /curaos:keep -->

---

## Surfaces

- Package surface
- Package ownership boundary

<!-- curaos:keep -->
<!-- /curaos:keep -->

---

## Media

- No media slot approved yet.

<!-- curaos:keep -->
<!-- /curaos:keep -->

---

## How it Works

| Area | Detail |
|---|---|
| Package | `@curaos/events` |
| Source | `backend/packages/events` |
| Domain | `neutral` |
| Layer | `package` |
| Exposure | Source available |

- Source path: `backend/packages/events`
- Generated documentation owner: `tools/codegen/src/repo-docs-emit.ts`



---

## API and Usage

See [docs.curaos.abualruz.com](https://docs.curaos.abualruz.com) (interim).

See [API reference](./src/index.ts) or generated TypeDoc.



---

## Status

public alpha

- Docs generated from `tools/codegen/src/repo-docs-emit.ts`.
- Public documentation: [docs.curaos.abualruz.com](https://docs.curaos.abualruz.com).

---

## Security

See [SECURITY.md](./SECURITY.md) for vulnerability reporting policy.

Public source is limited to integration edges and generated contract/client surfaces.

Private material stays out of this README:

- Generator templates
- Internal deployment automation
- Tenant operations data
- Roadmap and pricing internals

---

## Sending events: `@curaos/events/outbox`

An event is written in the transaction of what it tells of, and sent to Kafka afterwards. The library replaces the copies of `domain-outbox` and `kafka-outbox` in the services.

```ts
const orderMoved = defineEvent(
  'curaos.order.moved.v1',
  { topic: 'curaos.order.events.v1', person: false, key: 'order_id' },
  { order_id: uuid(), state: code(['open', 'done']), moved_at: instant() },
);
const outbox = new Outbox('order_core', new EventCatalog([orderMoved]));

await outbox.transaction(db, async (tx) => {
  await tx.db.execute(/* the change itself */);
  await tx.enqueue(orderMoved, { tenantId, value, once: [orderId, step], correlationId, occurredAt });
});
```

- **No free text.** There is no kind of field for it. An event carries ids, codes, times and versions; whoever needs the content reads it from the service.
- **Order** holds for each key within one topic, as in Kafka itself, with any number of copies of the service.
- **Sent** means confirmed by all replicas in sync. After a crash a message may come twice, with the same `event_id`.
- **Kafka away:** everything waits. **Refused for good** (too large, invalid): `hold` stops that key and rings, `skip` sets the message aside. `hold` is the default.
- **Same event again:** `once` names what makes it the same. Other content is an error, unless the caller says `repeat: 'first'`.

`startOutboxSender` runs the sending and refuses to start without `OUTBOX_SENDER_DATABASE_URL`, `KAFKA_BROKERS`, `KAFKA_USERNAME`, `KAFKA_PASSWORD` and `KAFKA_CA`, or with a database account that sees too little or may do too much. Only `CURAOS_OUTBOX_RELAY=off` keeps events without sending them. Do not tie readiness to `sender.health()`: an outage of Kafka must not take the service away. The sender logs `ALARM` by itself, see below.

An event goes out when it is declared. A service that already has a `domain_outbox` and has not declared its events names their topics in `undeclaredTopics`, each one only after somebody has looked at what its events say: Kafka keeps them. Events of any other topic stay, hold nobody up, and the alarm names the topic. When a topic is named later, its old events go out after newer declared ones of the same topic and key, because they held nobody up: name a topic late only when its receivers can bear old after new.

`createOutboxTableSql`, `upgradeOutboxTableSql` and `outboxGrantsSql` give the table and the rights of the two accounts.

The live tests need `CURAOS_EVENTS_TEST_DATABASE_URL` and `CURAOS_EVENTS_TEST_KAFKA_BROKERS`, both local.

---

## Receiving events: `@curaos/events/inbox`

Messages go from Kafka into a table of the service first, and Kafka is told only when they are safe there. From the table each one has its effect once, in the transaction of the effect.

```ts
const orders = on(orderMoved, async (event, tx) => {
  if (!(await known(tx, event.value.order_id))) throw new MessageRefusedError('order_unknown');
  await move(tx, event.value);
}, { refuses: ['order_unknown'] });

const { receiver } = await startEventReceiver({
  receiver: { consumer: 'shipping.orders', schema: 'shipping', serviceDb, handlers: [orders] },
  connect,
});
```

| What happens | What the block does |
|---|---|
| The database is away, the code has a mistake, the handler is too slow | The message waits, with a growing pause up to a minute, and uses up no try. An error is logged at the first failure and every five minutes, with the number of the message, the event type and the name of the error, never its text. |
| The handler throws `MessageRefusedError` | Only this counts. After five times the message goes to `event_refused`. |
| The message itself is wrong (header, key, value, tenant, topic) | It goes to `event_refused` at once. |
| A message is refused | An error is logged with its number, without content. `whenRefused` of the event says whether the messages behind it with the same key wait (`hold`) or go on (`skip`). |
| Somebody has looked at it | `retry(id, who)` takes it again before all that wait behind it. `letGo(id, who)` lets the others go on. The message stays in the table. |

Messages with the same key keep their order, over all copies of the service. `createInboxTablesSql` and `inboxGrantsSql` give the tables and the rights of the two accounts. Messages that never failed go before those that did, so many bad ones cannot hold up a good one.

**The alarm rings by itself.** Receiver and sender look every minute (`alarmEveryMs`) and log an error with the word `ALARM` when the oldest message waits longer than five minutes (`alarmAfterSeconds`), when a given up one holds its key, or when the table cannot be read. `health()` gives the same figures, and so do three gauges with the labels `direction` (`in`, `out`) and `name`:

| Gauge | Rings when |
|---|---|
| `curaos_event_oldest_waiting_seconds` | above 300 |
| `curaos_event_holding` | above 0 |
| `curaos_event_last_good_round_timestamp_seconds` | only to look at: it stands still while one message waits |

A number that is missing has to ring too: the service is away, or it cannot read its table, or the database gives no answer for 10 seconds (`alarmLookMs`).

Give the client of the database a limit for a query as well (`query_timeout` of `pg`, some seconds above
`alarmLookMs`) and TCP keepalive. Without them a line that is dead without an error keeps the alarm ringing
until a restart, even when the database is back.

**Clearing.** The block clears neither table; both grow until the operator of the service clears them.

- `event_refused` keeps the whole content of each message. Delete a row when somebody has decided about it (`decision` is set) and the time for which the service has to keep such data is over. Never delete an undecided row: it holds its key.
- `processed_events` holds numbers only. A row may go when the event cannot come again: later than the retention of the Kafka topic, and later than anybody would send it again by hand. **Clearing it too early lets an old event have its effect a second time.**

 `CURAOS_EVENT_RECEIVER=off` switches the receiver off, aloud.

`DurableInboundConsumer` passes a message over after some tries even when only the database was away. Do not use it for anything new.

## Maintainers

- CuraOS Team - [GitHub](https://github.com/Cura-OS)

---

## Contributing

Contributions are handled through the repository maintainers. Public contribution guidelines are emitted for open and source-available repositories.

By contributing, you agree that your contributions will be licensed under the same license as this project.

---

## License

LicenseRef-CuraOS-BSL - CuraOS (Care Oriented Stack). See [LICENSE](./LICENSE) for details.
