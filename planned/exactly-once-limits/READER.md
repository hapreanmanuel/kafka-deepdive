# What "exactly once" means in Kafka

## The building blocks

- **Idempotent producer** (KIP-98): a producer id and per-partition sequence numbers let the broker
  drop duplicate batches from retries. One producer session, one partition at a time.
- **Transactions** (KIP-98): a producer with a `transactional.id` writes to several partitions and
  commits the consumer's offsets (`sendOffsetsToTransaction`) in one atomic unit. A transaction
  coordinator on a broker records the outcome; commit or abort markers are written to every
  partition involved.
- **`read_committed` consumers:** with `isolation.level=read_committed` a consumer skips records of
  aborted transactions and doesn't read past the last stable offset (the first offset of a still
  open transaction). The default is `read_uncommitted`, which sees everything.
- **Fencing:** when a producer with the same `transactional.id` initialises, the coordinator bumps
  an epoch and rejects the older producer: a zombie that wakes up can no longer commit. KIP-447
  (Kafka 2.5) added fencing based on the consumer group's metadata, so one transactional producer
  per application instance is enough instead of one per input partition.

## Where it stops

Exactly-once covers reads from Kafka, writes to Kafka, and the offsets, all in the same cluster.
Anything else the processing does is outside the transaction:

- a database write, an HTTP call to a payment provider, an email: done again after an abort;
- records read by a `read_uncommitted` consumer: aborted output is visible;
- a producer without transactions writing the same business event twice: two records, as far as
  Kafka knows;
- another system reading the output topic and acting on it: its own at-least-once.

Hence the usual phrasing: Kafka gives exactly-once *processing* within Kafka; end to end, the
effects outside Kafka need idempotency.

## Costs

Transactions add a round trip to the coordinator per transaction, commit markers in every
partition, and latency for `read_committed` consumers, which wait for transactions to close.
Throughput depends on batching many records per transaction.

## Key points

- EOS = idempotent producer + transactions + `read_committed` consumers + fencing.
- It makes consume-process-produce within Kafka atomic; side effects outside Kafka repeat on abort.
- Downstream consumers must opt in with `read_committed`, or they see aborted records.

## Sources

- [KIP-98: Exactly Once Delivery and Transactional Messaging](https://cwiki.apache.org/confluence/display/KAFKA/KIP-98+-+Exactly+Once+Delivery+and+Transactional+Messaging)
- [KIP-447: Producer scalability for exactly once semantics](https://cwiki.apache.org/confluence/display/KAFKA/KIP-447%3A+Producer+scalability+for+exactly+once+semantics)
- [Confluent: Exactly-once semantics are possible: here's how Kafka does it (Neha Narkhede, 2017)](https://www.confluent.io/blog/exactly-once-semantics-are-possible-heres-how-apache-kafka-does-it/)
- [Confluent: Transactions in Apache Kafka (Apurva Mehta, Jason Gustafson)](https://www.confluent.io/blog/transactions-apache-kafka/)
- [`KafkaProducer` Javadoc: transactions](https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/producer/KafkaProducer.html)
- [Kafka documentation: consumer configs, `isolation.level`](https://kafka.apache.org/documentation/#consumerconfigs_isolation.level)
