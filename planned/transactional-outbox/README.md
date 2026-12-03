# Transactional outbox

**Some accepted bets never reached settlement, and settlement once paid a bet that the wallet had
rolled back.**

## Lesson

A service that writes to its database and publishes to Kafka does a dual write: two systems, no
shared transaction, so a crash or failure between them leaves one done and the other not. The
outbox writes the event into a table in the same database transaction as the business change; a
separate relay publishes rows from that table to Kafka. The event is published if and only if the
change committed, at least once, so consumers stay idempotent.

## Steps

The thread: both orders of the dual write fail, then the outbox, then what the relay still gets
wrong.

1. **Write, then publish.** The bet is committed, the service crashes before `send`: settlement
   never hears of it. Publishing inside the transaction instead: the transaction rolls back after
   the send, and settlement processes a bet that doesn't exist.
2. **The outbox.** The event row is inserted in the same transaction as the bet; a relay polls the
   table, publishes, and marks rows sent. The test crashes at each point and checks nothing is lost
   or invented.
3. **The relay's own failures.** The relay crashes after publishing but before marking the row:
   the event goes out twice. Two relay instances: rows claimed with `FOR UPDATE SKIP LOCKED`.
   Ordering per key holds only if rows are published in order for that key.

## Tools

Kafka and PostgreSQL (Testcontainers), JDBC, plain `KafkaProducer`, a polling relay; change data
capture with Debezium only in the reader.

## Connects to

Idempotency-keys-and-deduplication (the duplicates the relay produces), exactly-once-limits (why a
Kafka transaction doesn't fix a dual write), partitions-and-key-ordering (the relay must keep per-key
order).
