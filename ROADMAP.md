# Roadmap

The scenarios still to build, in the order they're meant to be built. Each is named after its
lesson and gets its number when it's built. Built scenarios are listed in the README.

Each core scenario has a draft in `planned/<lesson-name>/`: the lesson, the planned steps, and a
first reader with sources. Building a scenario moves its draft to `NN-lesson-name`.

## Consuming

- **offset-commits:** after a deploy, some bets are never settled and others are settled twice.
  The committed offset is the next record to read; auto-commit, committing before processing
  (lost on a crash) and after it (redelivered on a crash); `commitSync` against `commitAsync`.
- **rebalances-mid-batch:** scaling the settlement service out pays some wins twice, and a slow
  batch makes the group rebalance over and over. Partitions revoked mid-batch, committing in
  `onPartitionsRevoked`, `max.poll.interval.ms`, eager against cooperative rebalancing, static
  membership, consumer lag.
- **idempotency-keys-and-deduplication:** a client retries "debit 10" after a timeout and the
  player pays twice; a consumer crash credits a win twice. An idempotency key stored in the same
  database transaction as the effect, with a unique constraint as the last guard, at the API and
  in the consumer.

## Kafka and the database

- **transactional-outbox:** a bet is accepted but never settled, or settled but rolled back.
  Writing to the database and Kafka is a dual write; the outbox table commits with the business
  row and a relay publishes it, at least once, so consumers stay idempotent.
- **exactly-once-limits:** a promotion engine counts each bet once inside Kafka, yet a bonus is
  still granted twice. Transactional producers, `sendOffsetsToTransaction`, `read_committed`
  consumers and fencing give exactly-once from topic to topic; a database write or a payment
  call is outside the transaction.

## Failures

- **retries-and-dead-letter-topics:** one malformed deposit event stops every deposit behind it.
  A poison record blocks its partition; blocking retries with backoff, a dead-letter topic, and
  what non-blocking retry topics cost in ordering.

## Spring Kafka

- **spring-kafka-vs-plain-clients:** the settlement consumer moved to Spring Kafka, and failed
  records now disappear without a trace. Listener containers, `AckMode`, `DefaultErrorHandler`
  and its default recoverer, `DeadLetterPublishingRecoverer`, and what Spring does with offsets
  that the plain consumer left to you.

## Left out

Possible continuations once the core is done, roughly by value for backend work:

- **producer-durability:** an acknowledged bet lost after a broker failure. `acks`,
  `min.insync.replicas`, unclean leader election. Needs a three-broker cluster.
- **share-groups:** Kafka 4's queue-style consumption, where records are acknowledged one by one
  instead of by offset; the closest thing to RabbitMQ and IBM MQ semantics.
- **log-compaction:** the latest balance per player kept as a compacted topic; tombstones.
- **change-data-capture:** the outbox relay replaced by Debezium reading the database log.
- **schema-evolution:** a producer adds a field and old consumers break; Avro or Protobuf with a
  schema registry.
- **kafkajs-vs-java-client:** the same consumer in Node.js and TypeScript, for stacks that use it.
- **diagnosis:** a symptom and the tools only, with two causes from earlier scenarios hidden in
  one flow.
