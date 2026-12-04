# Kafka client code in a real service

What production producer and consumer code looks like with the plain Java clients, how Spring
Kafka maps onto it, and how the scenarios in this repository relate to it.

## Reading a scenario

Each scenario module has two kinds of code:

- **`src/main`: the service.** Written the way a real service is, with one deliberate mistake per
  step for you to fix. Shortcuts that aren't the lesson are listed in the README's "In a real
  service" section.
- **`src/test`: test scaffolding.** Helpers that set up data, replay topics, slow calls down with
  Mockito spies or stand in for a crash. They exist to make a failure happen on cue and to
  measure it. They are test techniques, not patterns for production code.

## Producer

- **One producer per application, shared.** `KafkaProducer` is thread-safe, and its Javadoc notes
  that sharing one instance across threads is generally faster than having several: it batches
  records from all threads together. Create it at start-up, close it at shutdown.
- **Send asynchronously.** `send()` returns at once and delivers in the background, in batches.
  Pass a callback to handle the outcome. Wait on the returned future (`get()`) only where the
  business needs the confirmation before going on, for example before answering a client; waiting
  on every record turns batching off in practice and limits throughput to one round trip per
  record.
- **Know which errors reach you.** The producer retries transient errors by itself until
  `delivery.timeout.ms` (default 2 minutes) runs out. What reaches the callback is final: log it,
  count it, and decide what the business does with an event that was not published (the outbox
  exists for this, transactional-outbox).
- **State the settings that matter.** Even where they match the defaults, write down `acks=all`,
  `enable.idempotence=true` and a `client.id` that names the service, so a reader sees the
  guarantee and a library upgrade can't change it silently (the defaults changed in Kafka 3.0).
- **Close on shutdown.** `close()` waits for records still in the buffer to be sent.

## Consumer

- **One thread owns each consumer.** `KafkaConsumer` is not thread-safe. The usual shape is a
  dedicated thread running the poll loop, as in the scenarios.
- **Shut down with `wakeup()`.** Another thread calls `consumer.wakeup()`; the polling thread gets
  a `WakeupException`, leaves the loop and calls `close()` in a `finally`, which commits (if
  configured) and leaves the group cleanly instead of waiting for the session timeout. This is
  the pattern the `KafkaConsumer` Javadoc shows.
- **Choose the commit strategy on purpose.** Auto-commit or manual, before or after processing,
  synchronous or not (offset-commits).
- **Keep the time between polls bounded.** Processing longer than `max.poll.interval.ms` gets the
  consumer removed from its group (rebalances-mid-batch).
- **Handle failures per record.** A record that throws must not stop the loop forever: retry,
  dead-letter or skip, decided per kind of failure (retries-and-dead-letter-topics).
- **Make processing idempotent.** Every delivery guarantee short of a full transaction means some
  records arrive twice (idempotency-keys-and-deduplication).
- **Parallelise across keys only.** See partitions-and-key-ordering.

## Configuration and operations

- **Settings come from configuration,** not from code: bootstrap servers, security
  (`security.protocol`, SASL or TLS credentials), timeouts, group ids per environment.
- **Topics are created deliberately,** with their partition count, replication factor and
  retention set by whoever owns them, often through infrastructure-as-code. Brokers can create
  topics automatically on first use (`auto.create.topics.enable`, on by default), which teams
  usually switch off in production so a typo doesn't create a topic.
- **Observe the clients.** Both clients expose metrics (`metrics()`, also over JMX): send errors,
  retries, batch sizes, request latency. Consumer lag is watched from outside, per partition
  (`kafka-consumer-groups.sh --describe`, or a monitoring system).

## Testing

- **Integration tests against a real broker,** as in this repository: Testcontainers starts Kafka
  in Docker.
- **Unit tests without a broker:** `kafka-clients` ships `MockProducer` and `MockConsumer`, test
  doubles for code that takes a `Producer` or `Consumer` interface. Accepting the interface instead
  of building the client inside the class is what makes that possible.

## Spring Kafka

Spring for Apache Kafka wraps the same clients:

- **`KafkaTemplate`** is the shared producer; `send()` returns a `CompletableFuture`, so the
  asynchronous rules above still apply.
- **`@KafkaListener`** methods run in a listener container that owns the consumer thread, the poll
  loop, commits (`AckMode`), error handling (`DefaultErrorHandler`) and shutdown.
- **Settings** come from `spring.kafka.*` properties.

Most Java teams use it; spring-kafka-vs-plain-clients shows what it decides for you.

## Sources

- [`KafkaProducer` Javadoc](https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/producer/KafkaProducer.html)
- [`KafkaConsumer` Javadoc: multi-threaded processing, the poll loop and `wakeup()`](https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html)
- [Kafka documentation: producer configs](https://kafka.apache.org/documentation/#producerconfigs)
  (`acks`, `enable.idempotence`, `client.id`, `delivery.timeout.ms`)
- [Kafka documentation: consumer configs](https://kafka.apache.org/documentation/#consumerconfigs)
- [Kafka documentation: broker configs, `auto.create.topics.enable`](https://kafka.apache.org/documentation/#brokerconfigs_auto.create.topics.enable)
- [Kafka documentation: monitoring](https://kafka.apache.org/documentation/#monitoring)
- [`MockProducer` Javadoc](https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/producer/MockProducer.html),
  [`MockConsumer` Javadoc](https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/consumer/MockConsumer.html)
- [Spring for Apache Kafka reference](https://docs.spring.io/spring-kafka/reference/)
