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
- **Order** holds for each key, with any number of copies of the service.
- **Sent** means confirmed by all replicas in sync. After a crash a message may come twice, with the same `event_id`.
- **Kafka away:** everything waits. **Refused for good** (too large, invalid): `hold` stops that key and rings, `skip` sets the message aside. `hold` is the default.
- **Same event again:** `once` names what makes it the same. Other content is an error, unless the caller says `repeat: 'first'`.

`startOutboxSender` runs the sending and refuses to start without `OUTBOX_SENDER_DATABASE_URL`, `KAFKA_BROKERS`, `KAFKA_USERNAME`, `KAFKA_PASSWORD` and `KAFKA_CA`, or with a database account that sees too little or may do too much. Only `CURAOS_OUTBOX_RELAY=off` keeps events without sending them. Do not tie readiness to `sender.health()`: an outage of Kafka must not take the service away. Make it an alarm.

`createOutboxTableSql`, `upgradeOutboxTableSql` and `outboxGrantsSql` give the table and the rights of the two accounts.

The live tests need `CURAOS_EVENTS_TEST_DATABASE_URL` and `CURAOS_EVENTS_TEST_KAFKA_BROKERS`, both local.

---

## Maintainers

- CuraOS Team - [GitHub](https://github.com/Cura-OS)

---

## Contributing

Contributions are handled through the repository maintainers. Public contribution guidelines are emitted for open and source-available repositories.

By contributing, you agree that your contributions will be licensed under the same license as this project.

---

## License

LicenseRef-CuraOS-BSL - CuraOS (Care Oriented Stack). See [LICENSE](./LICENSE) for details.
