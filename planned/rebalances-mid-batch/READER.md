# Sharing partitions in a group

## What a rebalance is

A consumer group's partitions are assigned to its members. The assignment changes when a member
joins, leaves, is considered dead, or the topic's partitions change. Until Kafka 4.0's new
protocol, the members themselves computed the assignment: one member (the leader) ran the
assignor, and the group coordinator on a broker only relayed it.

## Two timeouts, two failure detectors

- `session.timeout.ms` (default 45 seconds): a background heartbeat thread proves the process is
  alive. Missing heartbeats for this long removes the member.
- `max.poll.interval.ms` (default 5 minutes): proves the poll loop is making progress. Not
  calling `poll()` for this long makes the consumer leave the group, even though its heartbeats
  are fine.

KIP-62 split the two (Kafka 0.10.1) so slow processing no longer looked like a dead process.
`max.poll.records` (default 500) caps how many records one `poll()` returns, and so how much work
sits between two polls.

## Rebalance protocols

- **Eager:** every member revokes all its partitions, the group re-forms, partitions are handed
  out again. Simple, and the whole group stops on every change.
- **Incremental cooperative** (KIP-429, `CooperativeStickyAssignor`): only partitions that move are
  revoked, over two rounds; everything else keeps processing. The consumer's default assignor
  list has been `[RangeAssignor, CooperativeStickyAssignor]` since Kafka 3.0, which allows
  upgrading to cooperative with rolling restarts.
- **Static membership** (KIP-345, `group.instance.id`): a member that restarts within the session
  timeout gets its partitions back without a rebalance. Useful for rolling deploys.
- **The new consumer protocol** (KIP-848, generally available in Kafka 4.0, `group.protocol=consumer`):
  the broker computes assignments and each member reconciles on its own, without a group-wide
  barrier. The classic protocol is still the default in 4.0, and most production clients use it.

## What the listener can and can't do

`onPartitionsRevoked` runs before a partition is taken away (in the polling thread, inside
`poll()`): the place to finish or abandon in-flight work and commit. `onPartitionsLost` runs when
the partitions are already gone (the member was removed), so committing there fails. A consumer
removed for being slow learns it only at its next `poll()`, after it may have written results for
records another member now owns: that duplicate is why processing still has to be idempotent.

With processing spread over worker threads, "commit what was processed" first means waiting for
the work in flight. One published Go pipeline marks the revoked partitions, waits for their
in-flight records, and commits the last contiguous offset before giving them up.

## Key points

- A rebalance hands uncommitted work to another consumer, which processes it again.
- Heartbeats prove the process is alive; `max.poll.interval.ms` proves the loop is. Slow
  processing breaks the second.
- Commit in `onPartitionsRevoked`, bound work per poll, prefer cooperative rebalancing and static
  membership; still make processing idempotent.

## Sources

- [Kafka documentation: consumer configs](https://kafka.apache.org/documentation/#consumerconfigs)
  (`session.timeout.ms`, `max.poll.interval.ms`, `max.poll.records`, `partition.assignment.strategy`,
  `group.instance.id`, `group.protocol`)
- [`ConsumerRebalanceListener` Javadoc](https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/consumer/ConsumerRebalanceListener.html)
- [KIP-62: Allow consumer to send heartbeats from a background thread](https://cwiki.apache.org/confluence/display/KAFKA/KIP-62%3A+Allow+consumer+to+send+heartbeats+from+a+background+thread)
- [KIP-345: Introduce static membership protocol](https://cwiki.apache.org/confluence/display/KAFKA/KIP-345%3A+Introduce+static+membership+protocol+to+reduce+consumer+rebalances)
- [KIP-429: Kafka Consumer Incremental Rebalance Protocol](https://cwiki.apache.org/confluence/display/KAFKA/KIP-429%3A+Kafka+Consumer+Incremental+Rebalance+Protocol)
- [KIP-848: The Next Generation of the Consumer Rebalance Protocol](https://cwiki.apache.org/confluence/display/KAFKA/KIP-848%3A+The+Next+Generation+of+the+Consumer+Rebalance+Protocol)
- [InfoQ: Building a session-ordered Kafka pipeline in Go (2026)](https://www.infoq.com/articles/apache-kafka-golang-session-ordered-pipeline/)
