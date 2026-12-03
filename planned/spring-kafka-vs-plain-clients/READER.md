# What the framework decides for you

## The listener container

A `@KafkaListener` method doesn't poll. A listener container owns a `KafkaConsumer`, runs the poll
loop on its own thread, calls the method for each record (or batch), and handles commits, errors,
rebalances and pausing. `concurrency` starts several containers, each with its own consumer, up to
the number of partitions.

## Commits

Spring sets `enable.auto.commit=false` on the consumer and commits itself, according to the
container's `AckMode`:

- `BATCH` (default): after all records from one `poll()` have been processed;
- `RECORD`: after each record;
- `TIME`, `COUNT`, `COUNT_TIME`: after an interval or a number of records;
- `MANUAL`, `MANUAL_IMMEDIATE`: when the listener calls `Acknowledgment.acknowledge()`.

All are at-least-once: commit after processing.

## Errors

When the listener throws, the container's error handler decides. The default is
`DefaultErrorHandler`: it seeks back so the failed record is redelivered, retries it with a
`FixedBackOff` of no delay and 9 retries (10 attempts in total), and then hands it to a recoverer.
The default recoverer logs the failure and moves on, so the record is skipped. Exceptions it
classifies as not retryable (deserialization errors among them) go to the recoverer at once.

`DeadLetterPublishingRecoverer` publishes the failed record to `<topic>-dlt` (by default the same
partition number) with the exception and origin in headers. Non-blocking retries (`@RetryableTopic`)
create retry topics with delays and a DLT, trading per-key order for throughput, as in
retries-and-dead-letter-topics.

## Transactions

With a `KafkaTransactionManager` the container starts a Kafka transaction around the listener and
sends the offsets to it, giving exactly-once within Kafka. A `@Transactional` database transaction
on the listener is a separate transaction: the two commit one after the other, and a failure
between them is the dual write of transactional-outbox. Spring documents this as best-effort
coordination, not atomicity.

## Key points

- The container owns the consumer: commits follow `AckMode`, after processing.
- `DefaultErrorHandler` retries 10 times in total and then, by default, logs and skips: configure a
  recoverer.
- A Kafka transaction and a database transaction in one listener are still two transactions.

## Sources

- [Spring for Apache Kafka reference](https://docs.spring.io/spring-kafka/reference/)
- [Spring for Apache Kafka: committing offsets](https://docs.spring.io/spring-kafka/reference/kafka/receiving-messages/message-listener-container.html#committing-offsets)
- [Spring for Apache Kafka: container error handlers (`DefaultErrorHandler`)](https://docs.spring.io/spring-kafka/reference/kafka/annotation-error-handling.html#default-eh)
- [Spring for Apache Kafka: publishing dead-letter records](https://docs.spring.io/spring-kafka/reference/kafka/annotation-error-handling.html#dead-letters)
- [Spring for Apache Kafka: transactions](https://docs.spring.io/spring-kafka/reference/kafka/transactions.html)
