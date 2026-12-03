# Two systems, one decision

## The dual-write problem

A database transaction and a Kafka send can't commit atomically together: there is no
transaction manager both take part in (Kafka doesn't support XA, the two-phase commit protocol
that distributed transaction managers use). Every ordering of the two writes has a failure window:

- **Commit, then send:** a crash or broker outage after the commit loses the event.
- **Send, then commit:** a failed commit leaves an event for a change that never happened.
- **Send inside the transaction:** the same as send-then-commit; the database can still roll back
  after Kafka accepted the record.

Retrying doesn't close the window; it only moves it.

## The outbox

Make the event part of the database change: insert it into an `outbox` table in the same
transaction as the business rows. The database now decides atomically whether both the change and
its event exist. Getting the row to Kafka is a separate, retryable job:

- **Polling relay:** a process reads unsent rows in order, publishes them, marks them sent (or
  deletes them). Simple; adds polling load and latency. Several relay instances claim rows with
  `SELECT ... FOR UPDATE SKIP LOCKED`, or one relay holds a lease.
- **Change data capture (CDC):** a tool such as Debezium reads the database's own change log (the
  PostgreSQL write-ahead log through logical replication, the MySQL binary log) and publishes
  outbox inserts. No polling and no "sent" flag; more infrastructure to run.

Either way the relay can publish a row and fail before recording that it did, so delivery is at
least once. Consumers deduplicate on the event id the outbox row carries.

## Alternatives and their costs

- **Listen to yourself:** publish only to Kafka, and have the service consume its own event to
  update its database. The event log becomes the source of truth; reads of your own writes become
  eventual.
- **Event sourcing:** the events are the data; no separate state to keep in sync. A large design
  change, not a fix.
- **Kafka transactions:** they make several Kafka writes and offset commits atomic, not a Kafka
  write and a database write (exactly-once-limits).

## Key points

- Database plus Kafka is a dual write; every ordering has a window where one side happens alone.
- The outbox turns it into one database transaction plus an at-least-once relay.
- Consumers still deduplicate; the relay keeps per-key order by publishing a key's rows in order.

## Sources

- [microservices.io: Transactional outbox pattern (Chris Richardson)](https://microservices.io/patterns/data/transactional-outbox.html)
- [Debezium: Reliable microservices data exchange with the outbox pattern (2019)](https://debezium.io/blog/2019/02/19/reliable-microservices-data-exchange-with-the-outbox-pattern/)
- [Debezium documentation: outbox event router](https://debezium.io/documentation/reference/stable/transformations/outbox-event-router.html)
- [PostgreSQL documentation: SELECT, the locking clause (`SKIP LOCKED`)](https://www.postgresql.org/docs/current/sql-select.html#SQL-FOR-UPDATE-SHARE)
- [PostgreSQL documentation: logical decoding](https://www.postgresql.org/docs/current/logicaldecoding.html)
