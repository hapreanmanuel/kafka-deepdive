# Exactly-once limits

**The promotions engine counts every bet exactly once towards a player's free-spin target, yet
some players received the same bonus twice.**

## Lesson

Kafka's exactly-once semantics (EOS) make a consume-process-produce loop atomic within Kafka: the
output records and the input offsets commit together in one transaction, consumers reading with
`read_committed` never see aborted output, and a transactional id fences off a zombie instance.
The guarantee ends where Kafka ends: a database write, an HTTP call, or an email inside the loop
happens again when the transaction aborts and the input is reprocessed.

## Steps

The thread: duplicates without transactions, exactly-once with them, and the side effect they
can't cover.

1. **At-least-once in a pipeline.** The bet counter reads bets and writes progress events; a crash
   between producing and committing offsets produces progress twice. Fix: a transactional
   producer, `sendOffsetsToTransaction`, and `isolation.level=read_committed` downstream.
2. **The zombie.** A paused instance resumes after its partitions moved and keeps producing. Fix:
   fencing with `transactional.id` (and the consumer group metadata passed with the offsets).
3. **The side effect.** The bonus grant calls the wallet (a database write) inside the transaction;
   an abort and retry grants it twice. No Kafka setting fixes it: the grant needs its own
   idempotency key.

## Tools

Kafka (Testcontainers), plain transactional `KafkaProducer` and `KafkaConsumer`, a consumer pause
or a stalled thread to stand for a zombie.

## Connects to

Idempotency-keys-and-deduplication (the fix for the side effect), transactional-outbox (database
plus Kafka), offset-commits (what transactions replace in a Kafka-to-Kafka pipeline).
