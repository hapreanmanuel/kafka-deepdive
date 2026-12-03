# Rebalances mid-batch

**Scaling the settlement service out paid some wins twice, and on busy evenings the group
rebalances over and over while the lag grows.**

## Lesson

When consumers join or leave a group, partitions move between them. Records a consumer has
processed but not committed are read again by the partition's next owner. A consumer that takes
longer than `max.poll.interval.ms` between polls is thrown out of the group, which triggers yet
another rebalance: the rebalance storm. The fixes are committing on revocation, bounding the work
per poll, and rebalance protocols that move fewer partitions.

## Steps

The thread: what a rebalance takes away, what causes one, and how to make it cheaper.

1. **Partitions revoked mid-batch.** A second consumer joins while the first is halfway through a
   batch; wins already credited are credited again by the new owner. Fix: a
   `ConsumerRebalanceListener` that commits what was processed in `onPartitionsRevoked`.
2. **The slow batch.** Settlement slows down (a busy database); the consumer exceeds
   `max.poll.interval.ms`, is removed, and the group keeps rebalancing. Fix: bound the work per
   poll (`max.poll.records`) or the time per record. The test measures rebalances and lag.
3. **Eager and cooperative.** With eager rebalancing every consumer stops and gives up all its
   partitions; with cooperative (incremental) rebalancing only the moved partitions stop. Static
   membership (`group.instance.id`) lets a restarting consumer come back without a rebalance.

## Tools

Kafka (Testcontainers), plain `KafkaConsumer` with a `ConsumerRebalanceListener`, short session
and poll timeouts set in the test, a second consumer joining to force a rebalance, lag read with
`Admin`.

## Connects to

Offset-commits (what is committed decides what is replayed), idempotency-keys-and-deduplication
(rebalances are a source of duplicates no listener fully removes), partitions-and-key-ordering
(lag per partition).
