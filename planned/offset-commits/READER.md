# Where a consumer has got to

## Why the consumer keeps the position

Traditional brokers such as RabbitMQ and IBM MQ track delivery per message: the broker hands a
message out, waits for an acknowledgement, and deletes or redelivers it. Kafka keeps the log and
lets each consumer group keep one number per partition. That makes reading cheap, lets many groups
read the same data independently, and allows rewinding, at the price of putting the "what have I
processed" question on the consumer.

## The three delivery guarantees

- **At most once:** commit, then process. A crash loses the records in between.
- **At least once:** process, then commit. A crash processes the records in between again.
- **Exactly once:** only where the processing result and the offset are stored atomically
  together: in a Kafka transaction (exactly-once-limits) or in the same database transaction as
  the business write.

## How auto-commit works

With `enable.auto.commit=true` (default), the consumer commits, inside `poll()` and on `close()`,
the offsets of the records returned by the previous `poll()`, at most every
`auto.commit.interval.ms` (default 5 seconds). With processing done on the polling thread before
the next `poll()`, that is at-least-once. Hand the records to another thread and the next
`poll()` can commit records nobody finished.

## Committing by hand

- `commitSync()` blocks and retries until it succeeds or hits an unrecoverable error.
- `commitAsync()` returns at once and does not retry: a retried old commit could overwrite a newer
  one.
- Committing specific offsets: the offset to commit is the *next* record to read, so last
  processed offset + 1.
- Committed offsets expire: a group with no members keeps them for `offsets.retention.minutes`
  (default 7 days); after that, `auto.offset.reset` decides where the group starts.

## Key points

- The committed offset is the next record to read, per partition, per group.
- Commit before processing loses records on a crash; after processing duplicates them. Pick
  at-least-once and make processing idempotent.
- Auto-commit is at-least-once only while processing finishes before the next `poll()`.

## Sources

- [Kafka documentation: consumer configs](https://kafka.apache.org/documentation/#consumerconfigs)
  (`enable.auto.commit`, `auto.commit.interval.ms`, `auto.offset.reset`)
- [`KafkaConsumer` Javadoc: offsets and consumer position, manual offset control](https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html)
- [Kafka documentation: design, message delivery semantics](https://kafka.apache.org/documentation/#semantics)
- [Kafka documentation: broker configs, `offsets.retention.minutes`](https://kafka.apache.org/documentation/#brokerconfigs_offsets.retention.minutes)
