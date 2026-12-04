# Partitions and key ordering

**Players complain that bets are refused for "insufficient funds" right after a win, and support
finds wins rejected as "settles a bet that was never placed". The rejections started after the
wallet topic got more partitions, and got worse when the wallet started processing events in
parallel.**

## Scope

- **Topics:** partitions, record keys and the default partitioner, per-key ordering, adding
  partitions to a live topic, consumer lag, keeping order while processing in parallel
- **Tools:** Kafka 4.1 (Testcontainers), plain `kafka-clients` (`KafkaProducer`,
  `KafkaConsumer`, `Admin`), JUnit 5, Mockito spies, Awaitility
- **Not covered:** committing offsets (offset-commits), rebalances (rebalances-mid-batch),
  producer retries in depth (see the [reader](READER.md#retries-and-the-idempotent-producer))

Background, other angles and real stories: [READER.md](READER.md).

## The problem

The casino's wallet service keeps every player's balance. The game servers don't call it
directly: they publish **wallet events** to a Kafka topic, and the wallet applies them as they
come: a deposit adds money, a bet takes the stake if the balance covers it, a settlement adds the
win (0 for a lost bet) for a bet that was placed earlier.

The wallet's rules are right only if it sees each player's events in the order they happened. A
bet processed before the win that paid for it is refused; a settlement processed before its bet
is refused. Order across *different* players doesn't matter at all.

Three changes, each sensible on its own, broke that order:

- the publisher keys every record by the event's own id, "to spread the load evenly";
- the platform team added partitions to the topic during a busy evening, so more wallet
  instances could share the load;
- the wallet consumer hands each record to a thread pool, to keep up at peak hours.

## Terms

- **Topic, partition:** a topic is split into partitions. Each partition is an append-only log:
  records are stored, and read, in the order they were written. Kafka promises order *within* a
  partition and nothing across partitions.
- **Offset:** a record's position in its partition: 0, 1, 2, and so on.
- **Record key:** an optional value sent with each record. The producer's default partitioner
  picks the partition from it: a hash of the key bytes (murmur2), modulo the number of
  partitions. Same key and same partition count: same partition. Records without a key are
  spread over partitions in batches.
- **Consumer group:** consumers sharing a `group.id` split the topic's partitions among them;
  each partition is read by one consumer of the group at a time. Consumers run at their own pace,
  so one partition can be far ahead of another.
- **Committed offset:** where a group has got to in each partition: the offset of the next record
  it will read. Stored by Kafka for the group.
- **Lag:** for each partition, the end offset (where the next record will be written) minus the
  group's committed offset: how many records the group still has to process.
- **`Admin`:** the client for managing topics and consumer groups: create topics, add
  partitions, read a group's committed offsets, read a partition's end offset.

## What you write

The code under test is in `src/main`, in package `deepdive.wallet`:

- `messaging/WalletEventPublisher` (step 1): publishes wallet events.
- `messaging/WalletTopic` (step 2): the platform team's tooling for the topic.
- `messaging/WalletConsumer` (step 3): reads the topic and applies events to the wallet.

Given and correct, not to change: `service/WalletService` (balances, the two rejection rules,
safe to call from several threads), the events in `model`, and the JSON serializer and
deserializer.

## How the tests work

Every test creates its own topic on a Kafka broker that Testcontainers starts in Docker, once per
test run.

Steps 1 and 2 don't run a consumer group: they test what a group *could* do. After publishing,
the test reads every partition back (`TopicReplay`) and replays them into a fresh wallet one
partition after another, **in every possible order**: with three partitions, six replays; with
six, 720. A real group, with consumers that each own some partitions and run at their own pace,
can come arbitrarily close to any of those orders, so if one of them gets a rejection, production
eventually will. The test logs which partitions each player's events landed in, and how many
orders went wrong.

Step 3 runs the real `WalletConsumer` on its own thread. To make a race happen on cue, the test
wraps the `WalletService` in a Mockito **spy**: every call still runs the real method, but the
test makes some calls slow first, the way a busy database would. The production code has no
hooks for it.

Everything in `src/test` (`TopicReplay`, `WalletDay`, the spies, committing a group's offsets by
hand through `Admin`) is test scaffolding: techniques to force a failure on cue and measure it,
not patterns for the service. The service is `src/main`. [Test techniques](../docs/test-techniques.md)
explains each of them.

## Steps

Where ordering is decided, from the producer to the consumer's threads:

1. The producer's key decides which partition, and so which order, an event joins.
2. The partition count is part of that decision too, so changing it moves keys.
3. Order read from a partition survives only as far as the consumer keeps it.

Once the tests pass, the Debrief at the end asks what the scenario taught.

### Step 1: the key decides the partition

**Lesson:** Kafka keeps order per partition, and the key is how you choose what shares a
partition: key by the thing whose events must stay in order.

**Look at:** the key in `WalletEventPublisher.publish`, the `ProducerRecord` constructors, and
the log lines saying which partitions each player landed in.

**Test:** `Step1KeyOrderingTest`. Eight players' sessions are published to a three-partition
topic; every partition order must leave each player on 5.00 with nothing rejected.

### Step 2: adding partitions moves keys

**Lesson:** the partition is the key's hash *modulo the partition count*, so adding partitions
sends many keys to a new partition, while their older records stay where they were. Until the
old records are processed, one player's events sit in two partitions, in no guaranteed order.

**Goal:** `scaleOut` decides on the spot. It scales out when that can't split a player's
unprocessed events, and otherwise returns `false` and leaves the topic as it is. It never waits,
and throws nothing.

**The picture:** for each partition, two positions matter.

```
partition 0:  [ e0 | e1 | e2 | e3 | e4 | e5 | e6 ]
                          ^                      ^
                 committed offset (2)      end offset (7)
                 next record the group     where the next record
                 will read                 will be written

lag = end offset - committed offset = 5 records still to process
```

Scaling out is safe only when the lag is 0 in every partition. Kafka keeps the two positions in
different places: the committed offset per consumer group (the group has saved it), the end
offset per partition (the log knows it). That's why they come from different calls. A partition
where the group has never committed has no committed offset at all: the group hasn't started it,
so everything in it is still to process.

**Look at:** `WalletTopic.scaleOut`; `Admin.listConsumerGroupOffsets` for the group's committed
offsets (it returns only partitions the group has committed in); `Admin.describeTopics` for the
topic's partitions, and `Admin.listOffsets` with `OffsetSpec.latest()` for where each one ends.
The test logs each player's partitions before and after the scale-out.

One detail that isn't the lesson:

- A running producer notices new partitions only when it refreshes its metadata
  (`metadata.max.age.ms`, 5 minutes by default). The test publishes the evening from a game
  server started after the scale-out, so its producer sees the new count at once.

**Test:** `Step2AddingPartitionsTest`. The first test scales out while the wallet's group hasn't
applied the morning's play yet, then publishes the evening's: every partition order must still
work. The second scales out while the group has caught up everywhere except one partition it
never committed in: the topic must stay as it is. The third scales out once the group has caught
up: the topic must then really get six partitions. Step 1 must be solved first.

A check of the group's lag protects the events already published. It doesn't stop producers
writing during the change, and it can't change the fact that a partition count can only go up.
The [reader](READER.md#adding-partitions-in-practice) covers how teams handle that.

### Step 3: order survives only as far as the consumer keeps it

**Lesson:** a partition hands records over in order, but a consumer that spreads them over a
thread pool throws that order away; parallelism is safe only *across* keys, never within one.

**Look at:** the loop in `WalletConsumer.run`, `ConsumerRecord.key()` (step 1 made it the player
id), `Executors.newSingleThreadExecutor()`, `close()` (it must still wait for every event handed
over), and the reader's [ordering inside the consumer](READER.md#ordering-inside-the-consumer).
The test logs how long the second player waited.

**Test:** `Step3ParallelProcessingTest`. The first test makes one player's settlement slow; the
next bet must still see the win. The second makes one player's settlement take five seconds;
another player's events, published after it, must be applied within two seconds anyway. Both
pass only when each player's events are applied one after another, and different players' events
don't wait for each other. The two players are `player-whale` and `player-minnow`: if your design
picks a thread from the key, check that these two keys don't get the same one.

## In a real service

The service code here takes shortcuts that aren't the lesson. A production wallet would differ
like this (more in [Kafka client code in a real service](../docs/kafka-client-code.md)):

- **Blocking sends.** `publish` waits for every record (`send().get()`), so the tests know each
  event is stored before they read the topic. A real publisher sends asynchronously with a
  callback, and waits only where the caller needs the confirmation.
- **Clients built inside each class.** The publisher and the consumer create their own clients
  from a bootstrap address. A real service creates one shared producer at start-up, takes all
  client settings from configuration, and passes the clients in, which also allows unit tests
  with `MockProducer` and `MockConsumer`.
- **Defaults left implicit.** `acks`, idempotence and `client.id` aren't stated. A real service
  writes down the settings its guarantees depend on.
- **Balances in memory.** `WalletService` keeps balances in a map; a real wallet keeps them in a
  database, which brings the dual write (transactional-outbox) and duplicate handling
  (idempotency-keys-and-deduplication) with it.
- **Auto-commit and no error handling per record.** Offsets are committed automatically and a
  failing event isn't handled; both are scenarios of their own (offset-commits,
  retries-and-dead-letter-topics).
- **Scale-out from code.** Partition counts are usually changed by the team that owns the topic,
  through infrastructure-as-code or an operations runbook, not by a service.

## Running

```
./mvnw test -pl 01-partitions-and-key-ordering -am
```

One step: add `-Dtest=Step1KeyOrderingTest -Dsurefire.failIfNoSpecifiedTests=false`.

## Sources

- [Kafka documentation: concepts (topics, partitions, ordering)](https://kafka.apache.org/documentation/#intro_concepts_and_terms)
- [Kafka documentation: modifying topics](https://kafka.apache.org/documentation/#basic_ops_modify_topic):
  adding partitions doesn't move existing data, and partitions can't be removed
- [Kafka documentation: producer configs](https://kafka.apache.org/documentation/#producerconfigs)
  (`partitioner.class`, `enable.idempotence`, `max.in.flight.requests.per.connection`)
- [`Admin` Javadoc](https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/admin/Admin.html)
- [`ProducerRecord` Javadoc](https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/producer/ProducerRecord.html)

## Investigation path

Symptoms like these (events "impossible" in business terms, appearing under load or after a
change to the topic) call for:

- **Where each key lands:** read a few records with their partition and key
  (`kafka-console-consumer.sh --property print.key=true --property print.partition=true`), or
  compute it: the default partitioner is `murmur2(keyBytes) % partitions`.
- **Lag per partition:** `kafka-consumer-groups.sh --describe --group <group>` shows committed
  offset, end offset and lag; one partition far behind the others is where reordering across
  partitions shows up.
- **The topic's history:** when its partition count changed (`kafka-topics.sh --describe`, and
  the change log of whatever manages topics).
- **The consumer's threading:** what happens to records between `poll()` and the business code.

Connects to offset-commits (a thread pool also decides *when* an offset is safe to commit) and
rebalances-mid-batch (a partition moving to another consumer is another way order can bend).

## Debrief

### Questions
1. Wallet events were keyed by event id and every partition was read in order. Why did the
   wallet still reject a player's bet?

   The event id did not guarantee that all records for the same players land in the same
   partition, so it was changed to key by playerId instead. Kafka guarantees ordering only within
   a partition.

2. A topic goes from three partitions to six. Which of a player's records move, which stay,
   and why might a running producer keep using three?

   If the number of partitions grows, the records which were published stay in the partition they
   were published in, but new records with the same key might go to another partition. 
   The producer refreshes the topic metadata, like number of partitions periodically,
   around once every 5 minutes by default.

3. Admin.listConsumerGroupOffsets returns no entry for one partition. What does that say, and
   what is that partition's lag?

   If it returns no entry, it means that the consumer group has never committed an offset in the
   partition. The partition is lagging behind by the end offset of the partition, also readable
   from the kafka admin.

4. A consumer hands polled records to a fixed pool of eight threads. How can two events from
   the same partition end up applied in the wrong order?

   If we submit the tasks to a thread pool executor, we have no control on which thread it will
   end up running, so events may be processed out of order if we split the work in threads, even
   if the partition returned them ordered.

5. The wallet service runs as three instances in one consumer group, each with its own per-player
   lanes. Why does each player's order still hold?

   Because instances don't share partitions. Each kafka partition will be handled by a single
   server instance, which brings in an upper bound on the number of worker instances at max the
   number of kafka partitions.

### Lesson
What did this exercise teach you?

- From the producer's side it's important to understand how we control the partition where an
  event lands.
- Designing a topic well, with enough partitions upfront is the best recommendation.
- Consumers can process out of order even if kafka guarantees order within a partition if
  multi-threading is not implemented properly.
- Kafka's admin api has powerful operations that should be understood well and used cautiously.

### Feedback
2026-12-04: A good introduction for kafka-clients, with a look under the hood at some of the stuff
spring abstracts away. Fundamentals for kafka are explained well and the admin api is used hands
on. The coding itself was above my expectations in difficulty, and used testing tricks that are
interesting to study in themselves.
