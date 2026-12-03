# Idempotency keys and deduplication

**A player was charged twice for one bet after the game client retried a timed-out request, and
a consumer restart credited a win twice.**

## Lesson

Retries and redeliveries are normal: a client that times out can't know whether its request
succeeded, and an at-least-once consumer sees some records twice. The defence is the same at the
API and in the consumer: give each operation a unique key, record the key in the same database
transaction as the effect, and let a unique constraint refuse the second attempt.

## Steps

The thread: the duplicate from outside (the client), then from inside (Kafka), then at the same
moment (two at once).

1. **The client retry.** The wallet API applies "debit 10" twice when the client resends after a
   timeout. Fix: an idempotency key from the client, stored with the result, and the stored result
   returned on a repeat.
2. **The redelivered record.** A consumer writes the win and crashes before committing; after
   restart the win is credited again. Fix: the event id recorded in a processed-events table in the
   same transaction as the credit.
3. **Both at the same moment.** Two requests with the same key arrive together; a check-then-insert
   lets both through. Fix: the unique constraint decides, and the loser returns the winner's result
   (or a conflict while it is still running).

## Tools

Kafka and PostgreSQL (Testcontainers), plain `KafkaConsumer`, JDBC, the first scenario that uses
the `database` harness module.

## Connects to

Offset-commits (at-least-once is where the duplicates come from), transactional-outbox (the relay
publishes at least once, so consumers dedupe), exactly-once-limits (what Kafka can and can't
deduplicate for you), partitions-and-key-ordering (the idempotent producer covers only the
producer's own retries).
