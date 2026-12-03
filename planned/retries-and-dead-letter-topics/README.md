# Retries and dead-letter topics

**One malformed deposit event stopped every deposit behind it for an hour; after a quick fix, a
deposit was credited before the bonus rule it depended on.**

## Lesson

A consumer that can't process a record has three choices: retry it, skip it, or set it aside. In a
partition, a record that keeps failing blocks everything after it (a poison pill). Retrying in
place keeps order but stalls the partition; moving the record to a retry or dead-letter topic
keeps the partition moving but gives up its order relative to the records after it.

## Steps

The thread: the poison pill, the transient failure, and the price of moving failures aside.

1. **The poison pill.** A record that can't be deserialized makes the consumer fail on every poll,
   forever. Fix: catch the failure per record and publish the raw record, with the error in
   headers, to a dead-letter topic.
2. **Transient or permanent.** A record that fails because a dependency is briefly down should be
   retried with backoff, in place; a record that can never succeed should go to the dead-letter
   topic at once. Fix: classify the failure, retry the transient ones with a bounded backoff
   (pausing the partition instead of blocking the poll loop beyond `max.poll.interval.ms`).
3. **Non-blocking retries and order.** Retry topics with delays keep the main partition moving; the
   test shows a later event for the same player overtaking the one being retried, and the fix is a
   decision: which events may be retried out of order, and which must block their key.

## Tools

Kafka (Testcontainers), plain `KafkaConsumer` and `KafkaProducer`, record headers,
`KafkaConsumer.pause` and `resume`, `seek`.

## Connects to

Partitions-and-key-ordering (order per key), rebalances-mid-batch (blocking retries against
`max.poll.interval.ms`), spring-kafka-vs-plain-clients (the same choices as Spring configuration).
