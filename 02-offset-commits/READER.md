# Where a consumer has got to

## Why the consumer keeps the position

Traditional brokers such as RabbitMQ and IBM MQ track delivery per message: the broker hands a
message out, waits for an acknowledgement, and deletes or redelivers it. Kafka keeps the log and
lets each consumer group keep one number per partition. That makes reading cheap, lets many groups
read the same data independently, and allows rewinding, at the price of putting the "what have I
processed" question on the consumer.

One number per partition is also the limit. It can say "everything before offset 42 is done", but
it can't say "41 is done and 39 isn't". Whatever finishes out of order has to be tracked by the
consumer itself, and the committed offset can only move up to the first gap.

## How other systems answer the same question

- **RabbitMQ:** each message is acknowledged on its own. A consumer acknowledges after processing;
  messages delivered but not yet acknowledged go back to the queue when the consumer's channel or
  connection closes, including a crash. Out-of-order completion is no problem, since there is no
  single position to protect. The cost: the broker tracks every message in flight, and a message is
  gone once acknowledged, so there is no rewinding.
- **Amazon SQS:** a received message becomes invisible to other consumers for a visibility
  timeout; the consumer deletes it when done. If it doesn't, because it crashed or was too slow,
  the message reappears and someone else gets it. The same at-least-once trade, decided per
  message by a timer.
- **A database as the queue:** a table of jobs, each row claimed and marked done in the same
  transaction as the work itself. Exactly once is easy because the work and the "done" mark commit
  together, and that only works while the work lives in that same database.

Kafka's version of the last one: store the offsets in the same database transaction as the
results, and on start-up `seek()` to the stored position instead of using Kafka's committed
offsets. The `KafkaConsumer` Javadoc describes this under "Storing Offsets Outside Kafka".

## The three delivery guarantees

- **At most once:** commit, then process. A crash loses the records in between.
- **At least once:** process, then commit. A crash processes the records in between again.
- **Exactly once:** only where the processing result and the offset are stored atomically
  together: in a Kafka transaction (exactly-once-limits) or in the same database transaction as
  the business write.

## How auto-commit works

With `enable.auto.commit=true` (the default), the consumer commits, inside `poll()` and on
`close()`, the offsets of the records returned by the previous `poll()`, at most every
`auto.commit.interval.ms` (default 5 seconds). With processing done on the polling thread before
the next `poll()`, that is at-least-once: a commit only ever covers records already processed.
Hand the records to another thread and the next `poll()` can commit records nobody finished.

The same window once existed inside the client itself: in Kafka 0.9.0.0, `poll()` advanced the
position and sent the next fetch before returning, and an auto-commit could fire in between,
covering records the application had not even received yet (KAFKA-2942, fixed in 0.9.0.1).

## Committing by hand

- `commitSync()` blocks and retries until it succeeds or hits an unrecoverable error.
- `commitAsync()` returns at once and does not retry: by the time a retry ran, a later commit
  might already have succeeded, and the retry would move the group back. Its callback reports the
  outcome; a callback that wants to retry can compare against a counter of commits issued, as
  *Kafka: The Definitive Guide* suggests.
- The usual pattern: `commitAsync` inside the loop, where the next commit covers a failed one, and
  `commitSync` on shutdown, where nothing comes after it.
- Committing specific offsets: the offset to commit is the *next* record to read, so last
  processed offset + 1.
- Committed offsets expire: a group with no members keeps them for `offsets.retention.minutes`
  (default 7 days); after that, `auto.offset.reset` decides where the group starts.

## Committing with parallel processing

A consumer that processes one partition's records in parallel (lanes by key) finishes them out of
offset order. The committed offset is one number per partition and means "everything before this
is done", so it can only move up to the first record still unfinished: the **contiguous
watermark**. Records finished beyond it are processed again after a crash, which is at-least-once
as usual.

Two published designs do the same:

- The **Confluent Parallel Consumer**, an open-source library for processing one partition in
  parallel by key, tracks completion per record. It commits the contiguous watermark, and stores
  which records beyond it are already done in the commit's metadata, so that after a restart it
  can skip them instead of processing them again.
- A **Go pipeline for per-session ordering**, described on InfoQ, processes sessions in parallel
  and commits only the highest contiguous completed offset, draining work in progress when
  partitions are revoked.

## Stories

- **New Relic: auto-commit in a real pipeline.** A New Relic engineer describes both failures of
  auto-commit on their own Kafka services. A service OOM-killed (out of memory) after an
  auto-commit covered records it had buffered but not processed loses them. A service that
  processed a batch and died before the next commit processes it again on another instance. Their
  conclusion: no setting fixes both. They name the options (a framework with exactly-once
  processing, or accepting the risk) and, for accepting it, document it and alert on processes
  killed by the system.
- **Kafka 0.9.0.0's own auto-commit window.** KAFKA-2942, above: the client committed records it
  had not yet handed to the application. A crash in that window lost them. It was fixed in 0.9.0.1,
  a reminder that "commit what was returned" is only as safe as the moment it runs.

## Key points

- The committed offset is the next record to read, per partition, per group.
- Commit before processing loses records on a crash; after processing duplicates them. Pick
  at-least-once and make processing idempotent.
- Auto-commit is at-least-once only while processing finishes before the next `poll()`.
- A consumer that commits every N records must commit on shutdown, or every deploy repeats up to N.
- With records finishing out of order, commit up to the first unfinished one, never past it.

What you'd tell a teammate: the committed offset is a promise about every record before it, so
commit only what you could swear to after a crash, and expect the work after it to run again.

## Sources

- [Kafka documentation: consumer configs](https://kafka.apache.org/documentation/#consumerconfigs)
  (`enable.auto.commit`, `auto.commit.interval.ms`, `auto.offset.reset`)
- [`KafkaConsumer` Javadoc](https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html):
  offsets and consumer position, automatic offset committing, manual offset control, storing
  offsets outside Kafka
- [Kafka documentation: design, message delivery semantics](https://kafka.apache.org/documentation/#semantics)
- [Kafka documentation: broker configs, `offsets.retention.minutes`](https://kafka.apache.org/documentation/#brokerconfigs_offsets.retention.minutes)
- Gwen Shapira, Todd Palino, Rajini Sivaram, Krit Petty, *Kafka: The Definitive Guide*, 2nd
  edition (O'Reilly, 2021), chapter 4, "Commits and Offsets"
- [RabbitMQ: consumer acknowledgements and publisher confirms](https://www.rabbitmq.com/docs/confirms)
- [Amazon SQS: visibility timeout](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-visibility-timeout.html)
- [New Relic: Navigating Kafka's auto-commit: avoiding duplication and data loss (2024)](https://newrelic.com/blog/best-practices/kafka-consumer-config-auto-commit-data-loss)
- [KAFKA-2942: Inadvertent auto-commit when pre-fetching can cause message loss](https://issues.apache.org/jira/browse/KAFKA-2942)
- [Introducing the Confluent Parallel Consumer](https://www.confluent.io/blog/introducing-confluent-parallel-message-processing-client/)
- [InfoQ: Building a session-ordered Kafka pipeline in Go (2026)](https://www.infoq.com/articles/apache-kafka-golang-session-ordered-pipeline/):
  contiguous watermark commits, draining on revocation
