# Order in a distributed log

Background for partitions and key ordering: why Kafka orders only per partition, how other
systems answer the same question, what changing a topic costs, and what happened to systems that
assumed more order than they had.

## Why only per partition

A single ordered log can only grow as fast as one machine can append to it and one consumer can
read it. Kafka's unit of scale is the partition: each one is an ordered log on one leader broker,
and a topic's throughput is the sum of its partitions. Total order across a topic would mean
every write goes through one place, which is exactly what partitioning exists to avoid.

So Kafka makes a narrower promise: records in one partition are stored and delivered in the
order they were written. Everything else is the application's choice of *what* shares a
partition. That's the key. A good key is the smallest unit whose events must stay in order:

| Key | Order kept for | Parallelism | Typical trouble |
|---|---|---|---|
| none | nothing | best, spread in batches | anything that needs order |
| event id | nothing (unique keys) | even spread | same as none, but looks deliberate |
| bet id | one bet's events | high | a player's bets race each other's wins |
| player id | one player's events | as many players as partitions | a very active player makes one partition hot |
| game table id | everyone at one table | low | one busy table becomes a bottleneck |
| constant | everything | one partition | the whole topic is as fast as one consumer |

The order exists only inside one partition of one topic. Two related events published to two
different topics ("bet placed" on one, "bet settled" on another) have no order relative to each
other at all, whatever their keys: events that must stay in order share a topic as well as a key.

The wallet needs player order, so player id is the key. A whale who plays thousands of rounds an
hour makes their partition busier than others, which is the usual price of a key: **ordering
scope against parallelism**, and hot keys.

## How the partitioner picks

For a record with a key, the default partitioner computes `murmur2(keyBytes)`, makes it
positive, and takes it modulo the number of partitions. It's deterministic and the same in every
Java client, so a key's partition can be computed offline. Other clients don't always agree:
librdkafka-based clients (C, Python, Go, .NET) default to a different hash (CRC32-based
`consistent_random`) unless set to `murmur2_random`, so a Java producer and a Python producer can
send the same key to different partitions. Teams that mix languages on one topic set the
partitioner explicitly.

For records *without* a key, Kafka 2.4 introduced the sticky partitioner (KIP-480): fill a batch
for one partition, then switch, instead of round-robin per record, because bigger batches are
cheaper. Kafka 3.3 refined it (KIP-794) to switch after a fixed amount of data, so slow brokers
don't attract more records. Neither keeps any order for anything.

## Adding partitions in practice

Adding partitions changes `% partitions`, so roughly half the keys move when you double the
count, and existing records never move. Kafka can't shrink a topic either.

The switch isn't even instant. A producer learns the partition count from its metadata, which it
refreshes every `metadata.max.age.ms` (5 minutes by default) or after an error. For up to five
minutes after the change, producers that have refreshed and producers that haven't send the same
key to different partitions, so one player's events can alternate between two partitions while
the change spreads.

Teams handle it in a few ways:

- **Over-partition at creation.** Size for the throughput expected in a year or two, not today.
  This is the most common advice, and why many keyed topics start with dozens of partitions.
  The cost is more open files, more memory for batches on each producer, and longer leader
  elections when a broker fails.
- **Drain, then scale.** Pause producers, wait until every consumer group's lag on the topic is
  zero, add partitions, resume. Correct, but it's an outage for the producers, and every group
  reading the topic has to be caught up, not just one.
- **Migrate to a new topic.** Create `wallet-events.v2` with more partitions, switch producers to
  it, let consumers finish the old topic before they start on the new one. No pause, more
  coordination.
- **Don't depend on partition-level order.** Make consumers tolerate reordering: version numbers
  on events, or a settlement that waits for its bet. More code in every consumer, but the topic
  can then change freely.

Step 2's guard, refusing to scale while the group is behind, is the consumer half of "drain,
then scale".

## Ordering inside the consumer

A consumer gets records from each of its partitions in order. What it does next decides whether
the order survives. Three common shapes:

- **One thread, one record at a time.** Order kept, throughput limited by the slowest record.
  Scaling means more partitions and more consumers.
- **A thread pool for everything.** Fast, and order is gone; this is step 3's given code. It
  also makes committing offsets unsafe, since a later record can finish before an earlier one
  (offset-commits).
- **Lanes by key.** Records with the same key go to the same single-threaded lane; different
  keys run in parallel. Order kept per key, parallelism beyond the partition count.

Lanes by key is what the Confluent Parallel Consumer did as a library, with offset tracking
per record so commits stay safe. Kafka 4 added **share groups** (KIP-932): a queue-like way to
consume where records from one partition go to many consumers and are acknowledged one by one.
They give up order completely, so for keyed order the answer is still partitions, or lanes.

## Retries and the idempotent producer

There's one more place where order can bend: the producer itself. A producer may have several
requests in flight per broker (`max.in.flight.requests.per.connection`, default 5). If request 1
fails and is retried after request 2 succeeded, records land out of order, and a request that
timed out but actually succeeded gets written twice.

The **idempotent producer** fixes both within a partition: the broker assigns the producer an id,
every batch carries a sequence number, and the broker rejects duplicates and gaps. It has been on
by default since Kafka 3.0 (KIP-679), and requires `acks=all`, retries enabled and at most 5
requests in flight. It doesn't cover an application that calls `send` again itself after an
error: that's a new record as far as Kafka knows (idempotency-keys-and-deduplication).

## How other systems answer it

- **RabbitMQ:** a queue delivers in order to one consumer, but competing consumers on one queue
  process in parallel and lose it. Teams use a **single active consumer** per queue, or the
  **consistent-hash exchange**, which spreads messages over several queues by a routing key: the
  same idea as Kafka's key-to-partition hash, by hand.
- **Google Pub/Sub:** no partitions to manage. A message can carry an **ordering key**, and Pub/Sub
  delivers messages with the same key in order, while different keys go out in parallel. Kafka's
  key-to-partition mapping is handled by the service, at the cost of throughput per key.
- **Azure Service Bus:** **sessions**. Messages carry a session id; a receiver that accepts a
  session gets an exclusive lock on it and its messages in order, while other sessions go to
  other receivers. The same per-key idea as Pub/Sub's ordering keys, with the lock made explicit.
- **DynamoDB Streams:** the change stream of a table is ordered per item (per primary key), not
  across items, and keeps records for 24 hours.
- **A database:** a table has no order of delivery at all; an outbox or a change stream adds one
  (transactional-outbox).

The common thread: nobody offers total order at scale. Everyone offers order per *something*, and
the design work is choosing the something.

## Real stories

**The default that didn't apply, 2021–2022.** Kafka 3.0 was meant to turn on the idempotent
producer by default (KIP-679), protecting every producer from duplicates and reordering on retry.
A bug in the configuration validation meant the new default never took effect: in 3.0.0 and
3.1.0, idempotence stayed off unless set explicitly (KAFKA-13598). It was fixed in 3.0.1, 3.1.1
and 3.2.0, and turning it on exposed producers whose other settings conflicted with it
(KAFKA-13673). Lesson: check the effective configuration a client logs at start-up, not the one
in the release notes.

**A library built because partitions can't be added safely, 2020–2025.** Confluent's Parallel
Consumer was created because, in its authors' words, adding partitions breaks key-based ordering,
so teams that needed more throughput couldn't just scale the topic. It processed a partition's
records in parallel by key, tracked offsets per record, and became a widely used open-source
library. Confluent later deprecated it and points to Kafka's share groups for similar needs; share
groups don't keep per-key order, so for that use case the library lives on in a community fork.

**Cashback events on two topics, 2025.** An online grocery platform published "order cashback
created" and "order cashback updated" events to separate topics, and its consumers sometimes
processed an update before the creation it changed. Adding partitions was ruled out because it
doesn't restore order. The fix was one topic for all of an order's cashback events, keyed by order
id, with a Spring consumer dispatching by event type, plus a replay endpoint that republishes an
order's events in time order to recover. Two gaps a reader of this scenario can spot: the post
doesn't mention the producer settings that keep retries from reordering, and a replay republishes
events consumers have already seen, so they need deduplication.

**Sizing partitions up front.** Confluent's early guidance on choosing the number of partitions
(Jun Rao, 2015) already advised over-partitioning keyed topics for the throughput expected later,
because changing the count afterwards breaks the key-to-partition mapping that consumers rely on.
The advice is still the standard answer.

## Key points

- Kafka orders per partition only. The key chooses what shares a partition, so key by the entity
  whose events must stay in order, and no finer. Events on different topics have no order
  between them.
- Partition = hash(key) % partitions. Change the count and keys move, old records stay: plan the
  count up front, or migrate deliberately.
- A consumer keeps the order only if it processes each key's records one after another; parallel
  is fine across keys.
- The idempotent producer keeps retries from duplicating or reordering within a partition. It
  doesn't make the application's own retries safe.

## Sources

- [Kafka documentation: concepts and terms](https://kafka.apache.org/documentation/#intro_concepts_and_terms)
- [Kafka documentation: modifying topics](https://kafka.apache.org/documentation/#basic_ops_modify_topic)
- [KIP-480: Sticky Partitioner](https://cwiki.apache.org/confluence/display/KAFKA/KIP-480%3A+Sticky+Partitioner)
- [KIP-794: Strictly Uniform Sticky Partitioner](https://cwiki.apache.org/confluence/display/KAFKA/KIP-794%3A+Strictly+Uniform+Sticky+Partitioner)
- [KIP-679: Producer will enable the strongest delivery guarantee by default](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/165221843/KIP-679+Producer+will+enable+the+strongest+delivery+guarantee+by+default)
- [KAFKA-13598: idempotence not enabled by default](https://issues.apache.org/jira/browse/KAFKA-13598),
  [KAFKA-13673](https://issues.apache.org/jira/browse/KAFKA-13673)
- [KIP-932: Queues for Kafka (share groups)](https://cwiki.apache.org/confluence/display/KAFKA/KIP-932%3A+Queues+for+Kafka)
- [Introducing the Confluent Parallel Consumer](https://www.confluent.io/blog/introducing-confluent-parallel-message-processing-client/),
  [parallel-consumer on GitHub](https://github.com/confluentinc/parallel-consumer),
  [community fork](https://github.com/astubbs/parallel-consumer)
- [Kafka partitions are the wrong ordering abstraction; keys are (Conduktor)](https://www.conduktor.io/blog/kafka-partitions-are-the-wrong-ordering-abstraction-keys-are)
- [How to choose the number of topics/partitions in a Kafka cluster (Confluent, 2015)](https://www.confluent.io/blog/how-choose-number-topics-partitions-kafka-cluster/)
- [librdkafka configuration: `partitioner`](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md),
  [The importance of standardized hashing across producers (Confluent)](https://www.confluent.io/blog/standardized-hashing-across-java-and-non-java-producers/)
- [Kafka documentation: producer configs, `metadata.max.age.ms`](https://kafka.apache.org/documentation/#producerconfigs_metadata.max.age.ms)
- [RabbitMQ: single active consumer](https://www.rabbitmq.com/docs/consumers#single-active-consumer),
  [consistent hash exchange](https://github.com/rabbitmq/rabbitmq-server/tree/main/deps/rabbitmq_consistent_hash_exchange)
- [Google Pub/Sub: ordering messages](https://cloud.google.com/pubsub/docs/ordering)
- [Azure Service Bus: message sessions](https://learn.microsoft.com/en-us/azure/service-bus-messaging/message-sessions)
- [DynamoDB Streams: change data capture](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Streams.html)
- [kloia: How we solved Kafka event sequencing in our online grocery application (2025)](https://www.kloia.com/blog/how-we-solved-kafka-event-sequencing-in-our-online-grocery-application)
- [InfoQ: Building a session-ordered Kafka pipeline in Go (2026)](https://www.infoq.com/articles/apache-kafka-golang-session-ordered-pipeline/):
  lanes per session key, as in step 3
