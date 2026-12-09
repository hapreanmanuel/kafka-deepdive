# Sharing partitions in a group

## Why Kafka rebalances at all

A Kafka consumer group gives each partition to exactly one member. That is what keeps one
player's records in order (partitions-and-key-ordering), and it is what lets the group remember
its progress as one number per partition (offset-commits). The price is that ownership has to
change hands explicitly: when a member joins, leaves, or is thought dead, the whole mapping from
partitions to members is redone. That is a rebalance, and it is the moment where the guarantees
built on "one owner per partition" are at risk: two owners must never process the same partition
at once, and the new owner can only start from what the old one committed.

Brokers built around a shared queue have no such moment:

- **RabbitMQ, competing consumers:** every consumer takes messages from the same queue, one at a
  time, and acknowledges each. Adding a consumer changes nothing for the others; a consumer that
  dies has its unacknowledged messages put back in the queue. The cost: no ordering across
  consumers (a single active consumer is the workaround), and no position to rewind to.
- **Amazon SQS:** the same, with a visibility timeout instead of a connection: a message not
  deleted in time reappears for someone else. "Too slow" is decided per message, not per member.
- **Kafka share groups** (Kafka 4, KIP-932): a queue-like consumption mode where records are
  acknowledged one by one and members share partitions. Rebalances move far less, because
  ownership is no longer exclusive. Ordering per partition is given up in exchange.

Kafka's default stays the exclusive owner, because order per key and cheap, rewindable progress
are what most event pipelines need. Rebalances are the bill.

## The two clocks

A group has to tell a dead member from a slow one. It uses two separate clocks:

- `session.timeout.ms` (45 seconds by default): a background heartbeat thread proves the process
  is alive. Missing heartbeats for this long removes the member.
- `max.poll.interval.ms` (5 minutes by default): proves the poll loop is making progress. Not
  calling `poll()` for this long makes the consumer leave the group, though its heartbeats are
  fine.

Before KIP-62 (Kafka 0.10.1), heartbeats were sent from `poll()` itself, so slow processing
looked exactly like a dead process. Splitting the two let teams keep failure detection fast
(seconds) while allowing processing to take minutes.

`max.poll.records` (500 by default) caps how many records one `poll()` returns, and so how much
work sits between two polls. Raising `max.poll.interval.ms` instead is legitimate, but it costs
twice: a consumer that is truly stuck (a deadlock, an endless retry) keeps its partitions that much
longer before anyone notices, and with the classic protocol a rebalance waits up to that long for
every member to rejoin, so one slow member stretches every rebalance for the whole group.

## Keeping the poll loop short

When the time per record can't be bounded (a call to a payment provider, a large file), teams move
the work off the polling thread:

- The polling thread hands records to worker threads and calls `pause(partitions)`, so that
  `poll()` keeps being called (and keeps the member alive) without returning more records.
- When the workers finish, it commits their progress and calls `resume(partitions)`.
- On revocation, `onPartitionsRevoked` must wait for the work in flight on the revoked partitions,
  commit it, and only then return.

This is the same machinery as offset-commits' lanes, plus the listener of this scenario's step 1,
which is why most teams reach for a framework (Spring Kafka, the Confluent Parallel Consumer)
before writing it by hand. A published Go pipeline that processes sessions in parallel does
exactly this on revocation: it marks the revoked partitions, waits for their in-flight records,
and commits the last contiguous offset before giving them up.

## Rebalance protocols

- **Eager** (the classic protocol's original behaviour): every member revokes all its partitions
  at the start of the rebalance, the group re-forms, partitions are handed out again. Simple to
  reason about, and the whole group stops on every change.
- **Incremental cooperative** (KIP-429, `CooperativeStickyAssignor`, Kafka 2.4): members keep
  their partitions; only the ones that move are revoked, at the end of a first rebalance, and a
  second one assigns them. Everything else keeps being processed. The consumer's default assignor
  list has been `[RangeAssignor, CooperativeStickyAssignor]` since Kafka 3.0: it still uses
  `RangeAssignor`, and allows switching to cooperative with one rolling restart that removes
  `RangeAssignor` from every member's list.
- **Static membership** (KIP-345, `group.instance.id`): a member that restarts within the session
  timeout gets its partitions back without a rebalance. KIP-345's motivation is the rolling deploy:
  with ordinary members, every restarted instance leaves and rejoins, two rebalances each.
- **The consumer protocol** (KIP-848, generally available in Kafka 4.0, `group.protocol=consumer`):
  the coordinator on the broker computes assignments and each member reconciles on its own, without
  a group-wide barrier. Client-side assignors, `session.timeout.ms` and `heartbeat.interval.ms` move
  to the broker. The classic protocol is still the default in 4.x clients, and most production
  groups run it.

## What the listener can and can't do

`onPartitionsRevoked` runs on the polling thread, inside `poll()`, before a partition is taken
away: the place to finish or abandon in-flight work and commit. `onPartitionsLost` runs when the
partitions are already gone (the member was removed), so committing there fails, and the
consumer's default implementation simply calls `onPartitionsRevoked`, which is a trap for any
listener that commits.

A consumer removed for being slow learns it only at its next call into the consumer, after it may
have written results for records another member now owns. That duplicate is why processing still
has to be idempotent: no listener can commit work done after the member was already out.

## Stories

- **Confluent: eager against cooperative, measured.** Sophie Blee-Goldman describes how eager
  rebalancing stops every member, and how the pause grows with the number of partitions. In a
  benchmark of a stateful Kafka Streams application with 10 instances, a rolling restart paused
  processing for about 37 seconds in total with the eager protocol, and about 3.5 seconds with
  cooperative. One application, as the post itself says, but the order of magnitude is the point.
- **Red Hat: messages too big for the poll interval.** Two Red Hat engineers describe consumers
  handling large, complex messages that ran past the poll interval and were rebalanced out. Their
  options are the ones in this scenario: raise the interval carefully, process asynchronously
  (losing order), split the messages at the producer, or pause and resume while processing. Their
  Spring Kafka example goes as far as one record per poll.
- **A rebalance storm with an unlimited poll interval.** On the Confluent forum, a team running 10
  pods with 70 consumers over 60 partitions reported endless rebalances and growing lag, with
  `max.poll.interval.ms` set to its maximum. The explanation offered there: members that don't
  rejoin within the rebalance window set off another rebalance. A user's report and a theory, not
  a confirmed root cause, but a reminder that "just raise the timeout" doesn't end storms.

## Key points

- A rebalance only reaches a consumer inside `poll()`; what it takes away is everything processed
  since the last commit.
- Commit in `onPartitionsRevoked`, forget revoked partitions, never commit in `onPartitionsLost`.
- Heartbeats prove the process is alive; `max.poll.interval.ms` proves the loop is. Bound records
  per poll by the worst time per record.
- Eager rebalancing stops everyone; cooperative and the consumer protocol move only what changes;
  static membership skips the rebalance on a restart.
- Still make processing idempotent: an evicted member's last batch is repeated whatever the
  listener does.

What you'd tell a teammate: a rebalance takes away your uncommitted work and pauses whoever it
touches, so commit when partitions are revoked, keep each poll's work well inside the poll
interval, and use cooperative assignment and static membership so rebalances touch as little as
possible.

## Sources

- [Kafka documentation: consumer configs](https://kafka.apache.org/41/configuration/consumer-configs/)
  (`session.timeout.ms`, `max.poll.interval.ms`, `max.poll.records`, `partition.assignment.strategy`,
  `group.instance.id`, `group.protocol`)
- [Kafka documentation: consumer rebalance protocol](https://kafka.apache.org/41/operations/consumer-rebalance-protocol/)
- [`ConsumerRebalanceListener` Javadoc](https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/consumer/ConsumerRebalanceListener.html)
- [`KafkaConsumer` Javadoc: detecting consumer failures, `pause` and `resume`](https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html#failuredetection)
- [KIP-62: Allow consumer to send heartbeats from a background thread](https://cwiki.apache.org/confluence/display/KAFKA/KIP-62%3A+Allow+consumer+to+send+heartbeats+from+a+background+thread)
- [KIP-345: Introduce static membership protocol](https://cwiki.apache.org/confluence/display/KAFKA/KIP-345%3A+Introduce+static+membership+protocol+to+reduce+consumer+rebalances)
- [KIP-429: Kafka Consumer Incremental Rebalance Protocol](https://cwiki.apache.org/confluence/display/KAFKA/KIP-429%3A+Kafka+Consumer+Incremental+Rebalance+Protocol)
- [KIP-848: The Next Generation of the Consumer Rebalance Protocol](https://cwiki.apache.org/confluence/display/KAFKA/KIP-848%3A+The+Next+Generation+of+the+Consumer+Rebalance+Protocol)
- [KIP-932: Queues for Kafka](https://cwiki.apache.org/confluence/display/KAFKA/KIP-932%3A+Queues+for+Kafka)
- [RabbitMQ: consumers](https://www.rabbitmq.com/docs/consumers)
- [Amazon SQS: visibility timeout](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-visibility-timeout.html)
- [Confluent: From Eager to Smarter in Apache Kafka Consumer Rebalances (2020)](https://www.confluent.io/blog/cooperative-rebalancing-in-kafka-streams-consumer-ksqldb/)
- [Red Hat Developer: How to avoid rebalances and disconnections in Kafka consumers (2023)](https://developers.redhat.com/articles/2023/12/01/how-avoid-rebalances-and-disconnections-kafka-consumers)
- [Confluent forum: Kafka Streams rebalance storm](https://forum.confluent.io/t/kafka-streams-rebalance-storm/2063)
- [InfoQ: Building a session-ordered Kafka pipeline in Go (2026)](https://www.infoq.com/articles/apache-kafka-golang-session-ordered-pipeline/):
  draining in-flight work on revocation
