# When a record can't be processed

## Why Kafka has no built-in dead-letter queue

In RabbitMQ or IBM MQ a rejected message can be redelivered or routed to a dead-letter queue by the
broker itself, message by message: RabbitMQ through dead-letter exchanges, IBM MQ through a queue
manager's dead-letter queue and a message's backout count. Kafka's consumer only has a position per
partition: it can't skip one record and come back to it later without moving past it. Retries and
dead-letter topics are therefore built in the application, or by frameworks on top of the client
(Spring Kafka, Kafka Connect's `errors.deadletterqueue.topic.name`).

## The options

- **Retry in place, blocking:** keep retrying the same record with backoff. Order kept; the whole
  partition waits. Right for transient failures of a dependency everyone needs.
- **Skip and log:** move on. Loses the record; acceptable only for data nobody will miss.
- **Dead-letter topic (DLT):** publish the failed record, with the error and its origin (topic,
  partition, offset) in headers, to a separate topic; process the rest. Someone must own the DLT:
  alerting, inspection, replay after a fix.
- **Retry topics:** publish the failed record to a topic consumed after a delay (retry-1m,
  retry-10m), then to the DLT. The main partition keeps moving; the record is now out of order with
  later records for the same key.

## Replaying the dead letters

A dead-lettered record is out of its partition's order the moment it leaves, and replaying it
puts it behind everything published since. Azure Service Bus documents the same for its sessions:
a message dead-lettered after its maximum delivery count (10 by default) leaves the session, the
session carries on with the next message, and re-submitting it later gives it a new sequence
number, so its original order is lost. Replays need consumers that tolerate both the reordering
and the duplicate (idempotency-keys-and-deduplication).

## Classifying failures

- **Permanent:** can't deserialize, fails validation, violates a business rule. Retrying never
  helps; dead-letter at once.
- **Transient:** a timeout, a database failover, a rate limit. Retry with backoff and a cap.

Retrying a permanent failure only delays the DLT and blocks the partition meanwhile; dead-lettering a
transient one floods the DLT during every outage.

## Blocking without being thrown out

A consumer that sleeps in a retry loop stops calling `poll()` and is removed from the group after
`max.poll.interval.ms`. The usual pattern: `pause()` the partition, keep polling (paused partitions
return nothing), `seek()` back to the failed record and `resume()` when the backoff ends.

A record that neither succeeds nor fails, stuck in a hung call, blocks the same way. One published
Go pipeline forces such records to complete after a timeout and sends them to its dead-letter
queue: it gives up completeness for that record to keep the partition moving.

## Key points

- A record that always fails blocks its partition until something moves it aside.
- Classify: retry transient failures with backoff, dead-letter permanent ones at once.
- Non-blocking retries trade per-key order for throughput; decide per event type.
- A DLT without an owner and a replay path is a slow way of dropping data.

## Sources

- [Uber Engineering: Building reliable reprocessing and dead letter queues with Apache Kafka (2018)](https://www.uber.com/blog/reliable-reprocessing/)
- [`KafkaConsumer` Javadoc: `pause`, `resume`, `seek`](https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html)
- [Kafka documentation: Kafka Connect error handling configs](https://kafka.apache.org/documentation/#sinkconnectorconfigs_errors.deadletterqueue.topic.name)
- [RabbitMQ: dead letter exchanges](https://www.rabbitmq.com/docs/dlx)
- [Azure Service Bus: message sessions (delivery count, dead-lettering, resubmission)](https://learn.microsoft.com/en-us/azure/service-bus-messaging/message-sessions)
- [InfoQ: Building a session-ordered Kafka pipeline in Go (2026)](https://www.infoq.com/articles/apache-kafka-golang-session-ordered-pipeline/)
- [Spring for Apache Kafka: non-blocking retries](https://docs.spring.io/spring-kafka/reference/retrytopic.html)
