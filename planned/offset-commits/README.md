# Offset commits

**After a deploy, some bets were never settled and others were settled twice.**

## Lesson

A consumer group remembers its position per partition as a committed offset: the offset of the
next record to read. When that position is saved relative to the processing decides what a crash
costs: commit before processing and the records in flight are lost; commit after and they are
processed again. There is no third option with plain commits; the choice is which failure to
live with, and at-least-once plus idempotent processing is the usual answer.

## Steps

The thread: who commits, then when, then how, then what when records finish out of order.

1. **Auto-commit.** The given consumer runs with `enable.auto.commit=true` (the default) and hands
   records to a worker. A crash after the commit but before the worker finished loses bets.
   Lesson: auto-commit commits what `poll()` returned, not what was processed.
2. **Commit before or after.** Manual commits, placed before and after the settlement write; the
   test crashes the consumer between the two and counts lost and duplicated settlements.
3. **`commitSync` and `commitAsync`.** Async commits for throughput, and why a failed async commit
   is not retried (a later commit may already have succeeded); the usual pattern of async in the
   loop and sync on shutdown.
4. **Records finishing out of order.** With the lanes from partitions-and-key-ordering, records of
   one partition finish out of offset order: offset 7 can be done while 5 is still running.
   Committing the highest finished offset skips 5 if the consumer crashes. Fix: commit only up to
   the highest offset below which every record has finished (the contiguous watermark), + 1.

## Tools

Kafka (Testcontainers), plain `KafkaConsumer`, a crash simulated by a consumer that stops without
closing, `Admin.listConsumerGroupOffsets` to read what was committed.

## Connects to

Partitions-and-key-ordering (a thread pool also decides when an offset is safe to commit),
rebalances-mid-batch (a rebalance is the other moment a commit matters),
idempotency-keys-and-deduplication (making the duplicates of at-least-once harmless).
