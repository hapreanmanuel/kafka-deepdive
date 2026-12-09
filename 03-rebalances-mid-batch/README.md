# Rebalances mid-batch

**Since the settlement service was scaled out to a second instance, some players are paid twice
for the same winning bet. On busy evenings the service stops paying altogether: its lag climbs,
the logs fill with rebalances, and the same bets are paid again and again. Every deploy and every
new instance briefly stops payouts on all of them.**

## Scope

- **Topics:** consumer group rebalances, `ConsumerRebalanceListener` and committing when
  partitions are revoked, `max.poll.interval.ms` and `max.poll.records`, eager against
  cooperative rebalancing, Kafka 4's consumer group protocol, static membership
- **Tools:** Kafka 4.1 (Testcontainers), plain `kafka-clients` (`KafkaConsumer`, `Admin`),
  JUnit 5, Mockito spies, Awaitility
- **Not covered:** making a repeated payout harmless (idempotency-keys-and-deduplication),
  processing on worker threads with `pause()` and `resume()`, which this scenario's
  [reader](READER.md#keeping-the-poll-loop-short) only describes

Background, other angles and real stories: [READER.md](READER.md).

## The problem

When a round ends, the game server publishes a **settled bet** to the `bet-settlements` topic:
the bet's id, the player, and the win. The settlement service reads the topic and pays each bet:
it records a payout in the payouts table, which credits the player. Each bet must be paid exactly
once.

The topic has several partitions, and the service runs as several instances in one consumer
group. The group shares the partitions among the instances, and shares them again whenever an
instance joins, leaves, or is thought dead. Each of those moments is a **rebalance**. Offset
commits already covers what an instance commits after a crash or a deploy. This scenario is about
the rebalances in between, where partitions change hands while every instance is still running.

## Terms

- **Offset, committed offset:** a record's position in its partition, and the position a group
  has saved in Kafka per partition: the offset of the *next* record to read, so "every record
  before this one is done". A consumer that takes over a partition starts reading at the
  committed offset (offset-commits explains both in full).
- **Consumer group, member:** consumers sharing a `group.id`; each running consumer is a member.
  Every partition of the topic is assigned to exactly one member at a time.
- **Group coordinator:** the broker that keeps track of a group's members and committed offsets.
- **Rebalance:** the group hands out its partitions again. It starts when a member joins, leaves
  (a clean `close()` sends a leave request), or is considered failed.
- **Revoked, assigned, lost:** in a rebalance, a member's partitions are *revoked* (taken away
  while it is still a member in good standing), and it is *assigned* its new ones. A member that
  was already thrown out of the group finds its partitions *lost*: someone else may own them
  already.
- **`ConsumerRebalanceListener`:** an interface passed to `subscribe(topics, listener)`. The
  consumer calls its `onPartitionsRevoked`, `onPartitionsAssigned` and `onPartitionsLost`
  methods during a rebalance. They run on the polling thread, inside `poll()`: a rebalance
  can only reach a consumer while it is in `poll()`.
- **Lag:** how far a group is behind, per partition: the partition's end offset (where the next
  published record will go) minus the group's committed offset.
- **Heartbeat:** a small request a consumer sends to the coordinator every few seconds, from a
  background thread, to show it is alive.

## What you write

The code under test is in `src/main`, in package `deepdive.settlement`. Each step has its own
version of the settlement service's consumer, in `messaging`, so fixing one step doesn't change
what the next one starts from:

- `BatchCommitSettlementConsumer` (step 1): pays bets on the polling thread, commits every ten
  payouts, commits what it paid on shutdown. Offset-commits' step 2 consumer, with that step's fix.
- `PollBatchSettlementConsumer` (step 2): pays every bet a poll returned, then commits.
- `GroupSettlementConsumer` (step 3): the same loop, run as named instances of the service.

Each one is created from a `KafkaConsumer` built with its own `settings(...)`, so a change to a
consumer's settings belongs in that method.

Given and correct, not to change: `service/SettlementService` (pays every settlement it is given,
twice if given twice), `repository/PayoutRepository` (the payouts table, kept in memory, shared by
every instance the way a database would be), the `model` and the JSON serializer and deserializer.

## How the tests work

Every test creates its own topic and group on a Kafka broker that Testcontainers starts in
Docker, once per test run. The tests publish each settled bet to a partition they choose, so they
know which bets each instance owns. They start instances of the service on threads of their own,
add instances and stop them the way production would, and count what was paid.

- **Watching rebalances.** The test wraps each instance's consumer in a proxy that forwards every
  call. When the service subscribes, the proxy adds a rebalance listener of its own, which records
  every callback (revoked, assigned, lost, with the partitions) and then calls the service's own
  listener, if it has one. The tests log these callbacks, and step 3 checks them.
- **Reading the group from outside.** Committed offsets, partition ends and lag are read through
  `Admin`, the way `kafka-consumer-groups.sh --describe` reads them, without joining the group.
- **A busy database.** In step 2, the `SettlementService` is a Mockito **spy**: every call runs the
  real method, after a 50 ms pause.
- **A deploy.** The test calls the service's own `close()` and waits for its thread to end.

Each test logs what it measured: payouts and bets paid twice, committed offsets, lag, and the
rebalance callbacks each instance saw.

Everything in `src/test` (the proxy, the spy, reading offsets through `Admin`, publishing to a
chosen partition) is test scaffolding: techniques to force a failure on cue and measure it, not
patterns for the service. The service is `src/main`. [Test techniques](../docs/test-techniques.md)
explains each of them.

## Steps

What a rebalance takes away, then what sets one off, then how to make it cost less:

1. A rebalance takes partitions inside `poll()`, with whatever was paid since the last commit:
   save that progress when partitions are revoked, and forget the partitions you no longer own.
2. A poll loop that works longer than `max.poll.interval.ms` is thrown out of the group and
   repeats its batch forever: bound the work one poll hands the loop.
3. Even a clean rebalance stops work: hand out only the partitions that move, and let a
   restarting instance come back without one.

Once the tests pass, the Debrief at the end asks what the scenario taught.

### Step 1: partitions revoked between two commits

**Lesson:** a rebalance takes a consumer's partitions inside `poll()`; whatever it paid since its
last commit is paid again by the next owner, unless it commits in `onPartitionsRevoked`, and an
instance that still remembers a partition it lost will commit stale progress over the new owner's.

**Goal:** a new instance joining the group pays no bet twice, and no instance ever commits for a
partition it no longer owns. When partitions are revoked, the instance commits what it has paid
in them and forgets them.

**The picture:** two partitions, one instance (A) that has paid every bet but committed only up
to its last tenth payout.

```
partition 0:  [ a01 ... a08 | a09 ... a15 ]      partition 1:  [ b01 ... b12 ]
                            ^             ^                                    ^
              committed (8) +             + paid (15),          committed (12) +  paid (12)
                                            in A's memory only

B joins -> A's next poll(): A's partitions are revoked, the group hands them out again,
           each new owner starts at the committed offset -> a09 ... a15 are paid a second time
```

Kafka keeps the committed offset; the instance keeps `paid`, the offset after the last bet paid
in each partition, in memory. Between two commits, `paid` is ahead. A rebalance takes the
partitions away inside `poll()`, and nothing on that path commits `paid`. With the default
assignment (eager, explained in step 3) *every* partition is revoked from *every* member and then
handed out again, so even a partition that A gets back restarts from the committed offset, and A
pays those bets twice itself.

The fix goes into a `ConsumerRebalanceListener` given to `subscribe(topics, listener)`.
`onPartitionsRevoked(partitions)` runs on the polling thread, inside `poll()`, before the
partitions go to anyone else: the one moment where committing them is both possible and in time.
`commitSync(offsets)` fits here, since nothing comes after it to cover a failure, as at shutdown.
`onPartitionsAssigned` is called after every rebalance too and has nothing to do here.

Three traps:

- **Forget the revoked partitions.** Remove them from `paid` once committed. If they stay, every
  later commit from this instance carries `paid`'s old offset for them. Once such a partition is
  this instance's again (in the test, after B stops and A takes over B's partition), that commit
  moves the group's offset back over the progress B made there, and the next restart pays those
  bets again.
- **A listener is not a lambda.** `ConsumerRebalanceListener` has two abstract methods, so it is a
  class (an anonymous or inner one can reach `consumer` and `paid`). Both run on the polling
  thread, so `paid` needs no locking.
- **Lost is not revoked.** `onPartitionsLost` is called instead when the member was already thrown
  out of the group (step 2 shows how). A commit there fails, since another member may own the
  partitions by now. Its default implementation calls `onPartitionsRevoked`, so a listener that
  commits on revocation should override `onPartitionsLost` to forget the partitions without
  committing. No test here triggers it; step 2 shows when it happens.

Committing after every poll instead of every ten payouts would also leave nothing to lose when
partitions are revoked. The ten-payout commit stays: a poll can return up to 500 records, and a
crash repeats everything since the last commit.

**Look at:** `BatchCommitSettlementConsumer`: `run`, the `paid` map, the shutdown commit;
`Consumer.subscribe(Collection, ConsumerRebalanceListener)`,
`ConsumerRebalanceListener.onPartitionsRevoked` and `onPartitionsLost`, `Consumer.commitSync(Map)`.
The test logs the committed offsets when B joins and the callbacks each instance saw.

**Test:** `Step1RevokedPartitionsTest`. The first test has instance A pay 15 bets in partition 0
and 12 in partition 1, committing at its 10th and 20th payouts; instance B then joins, one more bet
is settled in each partition, and no bet may be paid twice. The second test adds 12 bets per
partition once both instances run, then stops B and, once A has taken B's partition over, stops A:
the group's committed offsets must then be at the end of both partitions.

### Step 2: the slow poll loop

**Lesson:** a consumer that doesn't call `poll()` within `max.poll.interval.ms` is thrown out of
the group even though its heartbeats are fine; its commit fails, it rejoins, reads the same batch
again, and if the batch is still too slow it never gets further. The cure is bounding the work one
poll returns, `max.poll.records`.

**Goal:** the service works through a backlog with a busy database without being removed from
the group: every bet paid once, the whole backlog committed, and the first assignment the only
rebalance.

**The picture:** one instance, one partition with a backlog of 100 bets, payouts taking 50 ms.

```
poll() returns 100 records (max.poll.records: 500 by default)
|-- pay 1 .. 100: 100 x 50 ms = 5+ s -----------------------------|-- commitSync()
|<-- max.poll.interval.ms: 2 s -->|                                     fails: no longer a member
                                  ^ the consumer leaves the group,
                                    the group rebalances               next poll(): rejoin, partition
                                                                       lost, position back to the
                                                                       committed offset: bet 1 again
```

Two clocks decide whether a member is alive:

- `session.timeout.ms` (45 seconds by default): the background heartbeat thread proves the process
  is alive. No heartbeat for that long and the coordinator removes the member.
- `max.poll.interval.ms` (5 minutes by default): proves the poll loop is making progress. If the
  application doesn't call `poll()` again within it, the consumer itself leaves the group, so that
  another member can take over its partitions, while its heartbeat thread is perfectly healthy.

`max.poll.records` (500 by default) is the most records one `poll()` returns. Together with the
time one record takes, it sets the time between two polls: records per poll × time per record must
stay well under `max.poll.interval.ms`.

The given loop pays every record of a poll, then commits. With 100 records waiting and the
database slow, one batch takes over 5 seconds. Two seconds in, the consumer leaves the group. The
loop doesn't know until `commitSync()`, which throws `CommitFailedException`: the member that
read the records is gone. The code logs it and polls again. That `poll()` rejoins, the listener
sees the partition as lost, the position goes back to the committed offset, and the same 100
records come back. A single slow batch has become an endless loop of payouts and rebalances. With
several instances, the partition moves to another member, which is just as slow: a rebalance storm.

The test scales production down: the group waits 2 seconds between polls instead of 5 minutes,
and a payout takes 50 ms (about 60 ms in practice, with scheduling) instead of seconds. The test
sets `max.poll.interval.ms` itself, on top of what `settings` returns, so raising it in `settings`
changes nothing; every other setting, `max.poll.records` included, is the one `settings` returns.
The step is to choose how many records one poll may hand the loop. Leave room for slow moments: a
common rule is to stay under half of `max.poll.interval.ms` at the worst expected time per record,
here a payout taking twice as long as the 60 ms measured.

Raising `max.poll.interval.ms` is the other fix teams reach for, and the
[reader](READER.md#the-two-clocks) explains what it costs: a stuck consumer is found that much
later, and with the classic protocol every rebalance can wait that long for a slow member. Fewer
records per poll costs more poll calls, which are cheap when the records are already fetched.

**Look at:** `PollBatchSettlementConsumer.settings` and `run`, `ConsumerConfig.MAX_POLL_RECORDS_CONFIG`,
`ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG`, `CommitFailedException`. The test logs, every second,
the lag, the payouts and the rebalances, and the callbacks at the end: count the `lost` ones.

**Test:** `Step2SlowPollTest`. 100 settled bets on one partition, payouts taking 50 ms, the group
waiting 2 seconds between polls. Within 30 seconds the lag must reach 0, no bet may be paid twice,
and the instance must see exactly one assignment.

### Step 3: eager and cooperative rebalancing, static membership

**Lesson:** with eager rebalancing every member gives up every partition on each rebalance, even
the ones it keeps; cooperative rebalancing revokes only the partitions that move, and static
membership lets a restarting instance take its partitions back without any rebalance.

**Goal:** a new instance joining makes the others give up only the partitions that move to it,
and restarting an instance (a deploy) leaves the other instances untouched.

**The picture:** four partitions; instance a owns all of them, then b joins.

```
eager (the default):                        cooperative:
  a: revoke 0 1 2 3   (stops paying)          a: revoke 2 3       (keeps paying on 0 1)
  -- group re-forms --                        -- group re-forms --
  a: assign 0 1       b: assign 2 3           b: assign 2 3

b restarts, not static:                     b restarts, static (group.instance.id = "b"):
  b leaves -> rebalance (a takes 2 3)         b's close() doesn't leave the group
  b joins  -> rebalance (a gives 2 3 back)    b joins as "b" again -> gets 2 3, no rebalance
```

**Who decides the assignment.** In the **classic protocol** (`group.protocol=classic`, the
default) the members compute it: one of them runs the **assignor** named by
`partition.assignment.strategy` and the coordinator relays the result. Assignors come in two
kinds:

- **Eager** (`RangeAssignor`, `RoundRobinAssignor`, `StickyAssignor`): at the start of every
  rebalance, each member's `onPartitionsRevoked` gets *all* its partitions, and nothing is paid
  until the group has re-formed.
- **Cooperative** (`CooperativeStickyAssignor`): members keep their partitions, and only those
  that move are revoked, at the end of the rebalance; a second, quick rebalance then hands them to
  their new owner. Everything else goes on being paid.

The default value is the list `[RangeAssignor, CooperativeStickyAssignor]`, and the documentation
says it "will use the RangeAssignor by default": a list is a way to switch protocols with rolling
restarts, and the group goes cooperative only once every member's list has dropped
`RangeAssignor`. So listing `CooperativeStickyAssignor` after `RangeAssignor` changes nothing.

Kafka 4 also ships the **consumer protocol** (`group.protocol=consumer`, KIP-848): the coordinator
computes assignments itself, each member gives up and takes partitions on its own, and no rebalance
stops the whole group. It is incremental by design. With it, `partition.assignment.strategy` (and
`session.timeout.ms`, `heartbeat.interval.ms`) can no longer be set on the client; assignors are
chosen on the broker. Either way passes this step; choosing between them is part of it: the classic
protocol with the cooperative assignor is what most production groups run today, the consumer
protocol is where Kafka is heading, and needs brokers that have it enabled (the Kafka 4.1 broker
the tests use has it on by default).

**Who is coming back.** Normally a member is a fresh identity every time it starts: a deploy that
restarts one instance means a leave (one rebalance) and a join (another). With **static
membership** (`group.instance.id`), the member has a name that survives the restart. A static
member's `close()` doesn't leave the group; the coordinator keeps its partitions for it until
`session.timeout.ms` runs out, and when an instance with the same name joins within that time, it
gets the same partitions back, with no rebalance. The price: if it doesn't come back, its partitions
go unpaid until the session timeout ends.

`settings` already receives `instance`, the name of this instance of the service (a pod name, in
Kubernetes), and uses it for `client.id`. The trap: `group.instance.id` must be unique among the
running instances (the documentation allows only one member with a given id in the group at a
time) and stable across restarts of one instance. Static membership works the same way with either
protocol. In the test, b's new version starts 8 seconds after the old one stopped: inside the
default 45-second session timeout, and long enough for the group to notice b is gone (with the
consumer protocol, members hear about a new assignment at their next heartbeat, every 5 seconds by
the broker's default).

This consumer commits after every poll, before the next one, so it needs no rebalance listener: a
rebalance can only reach it inside `poll()`, when every record it was given is paid and committed.
The whole step is in `settings`.

**Look at:** `GroupSettlementConsumer.settings`, `ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG`,
`CooperativeStickyAssignor`, `ConsumerConfig.GROUP_PROTOCOL_CONFIG`,
`ConsumerConfig.GROUP_INSTANCE_ID_CONFIG`. The tests log every callback instance a saw.

**Test:** `Step3IncrementalRebalanceTest`. The first test has instance a own four partitions, then
starts instance b: a must not be revoked any partition it keeps. The second starts a and b, then
restarts b with the same instance name 8 seconds later and settles five more bets per partition: a must see no
rebalance callback at all.

## In a real service

The service code here takes shortcuts that aren't the lesson. A production settlement service
would differ like this (more in [Kafka client code in a real service](../docs/kafka-client-code.md)):

- **Payouts in memory.** `PayoutRepository` stands for a database table. With a real database, a
  unique constraint on the bet id turns a repeated payout into a no-op; rebalances, crashes and
  evictions all repeat work, and only idempotent processing makes that harmless
  (idempotency-keys-and-deduplication).
- **Timeouts scaled down.** Production keeps `max.poll.interval.ms` near its 5-minute default and
  sizes `max.poll.records` from the slowest time per record it measures. Work whose time per
  record can't be bounded moves to worker threads, with the consumer paused and still polling
  (described in the [reader](READER.md#keeping-the-poll-loop-short)); the step 1 listener then also
  has to wait for the work in flight before committing.
- **Instance names.** `group.instance.id` comes from the deployment: a StatefulSet pod's stable
  name, or a host name. Teams pick the session timeout to cover a normal restart, and alert on
  lag, since a static member that never comes back holds its partitions until it expires.
- **Errors in the listener.** A commit that fails in `onPartitionsRevoked` is not handled here; a
  real service logs it and carries on, accepting that the new owner repays those records.
- **Defaults left implicit.** Session timeout and heartbeat interval aren't stated; a real service
  sets the ones its behaviour depends on, and takes them from configuration.
- **Shutdown.** A real service calls the consumer's shutdown from a JVM shutdown hook or its
  framework's lifecycle, and bounds how long it waits.

## Running

```
./mvnw test -pl 03-rebalances-mid-batch -am
```

One step: add `-Dtest=Step1RevokedPartitionsTest -Dsurefire.failIfNoSpecifiedTests=false`.

## Sources

- [Kafka documentation: consumer configs](https://kafka.apache.org/41/configuration/consumer-configs/):
  `max.poll.records`, `max.poll.interval.ms` (and static members reaching it),
  `session.timeout.ms`, `partition.assignment.strategy` (the default list uses `RangeAssignor`;
  upgrading by a rolling bounce), `group.instance.id`, `group.protocol`
- [Kafka documentation: consumer rebalance protocol](https://kafka.apache.org/41/operations/consumer-rebalance-protocol/):
  enabling `group.protocol=consumer`, the client configs it no longer accepts, server-side assignors
- [`ConsumerRebalanceListener` Javadoc](https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/consumer/ConsumerRebalanceListener.html):
  callbacks run in the user thread inside `poll()`, commit in `onPartitionsRevoked`, what
  eager and cooperative pass to it, `onPartitionsLost` and its default
- [`KafkaConsumer` Javadoc, detecting consumer failures](https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html#failuredetection):
  the consumer leaves the group when `poll()` isn't called in time, and `commitSync()` then throws
  `CommitFailedException`
- [`CommitFailedException` Javadoc](https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/consumer/CommitFailedException.html)
- [KIP-62: Allow consumer to send heartbeats from a background thread](https://cwiki.apache.org/confluence/display/KAFKA/KIP-62%3A+Allow+consumer+to+send+heartbeats+from+a+background+thread)
- [KIP-345: Introduce static membership protocol](https://cwiki.apache.org/confluence/display/KAFKA/KIP-345%3A+Introduce+static+membership+protocol+to+reduce+consumer+rebalances)
- [KIP-429: Kafka Consumer Incremental Rebalance Protocol](https://cwiki.apache.org/confluence/display/KAFKA/KIP-429%3A+Kafka+Consumer+Incremental+Rebalance+Protocol)
- [KIP-517: Add consumer metrics to observe user poll behavior](https://cwiki.apache.org/confluence/display/KAFKA/KIP-517%3A+Add+consumer+metrics+to+observe+user+poll+behavior)
- [KIP-848: The Next Generation of the Consumer Rebalance Protocol](https://cwiki.apache.org/confluence/display/KAFKA/KIP-848%3A+The+Next+Generation+of+the+Consumer+Rebalance+Protocol)

## Investigation path

Symptoms like these (duplicates clustered around scale-outs, deploys or busy periods, a group that
rebalances over and over while lag grows) call for:

- **The group's state and its members:** `kafka-consumer-groups.sh --describe --group <group>`
  (add `--members` and `--state`) shows lag per partition, who owns what, and whether the group is
  stable or rebalancing. A partition that changes owner every few minutes points at evictions.
- **The consumer's logs:** "consumer poll timeout has expired" is the eviction of step 2;
  `CommitFailedException` after a long batch is the same story from the polling thread.
- **Time per poll:** records per poll × time per record, measured, against `max.poll.interval.ms`.
  The consumer's metrics `time-between-poll-avg` and `time-between-poll-max` (KIP-517) show it
  directly.
- **The rebalance listener:** whether there is one, what it commits, and whether the service
  forgets revoked partitions.
- **The group's protocol and assignor:** `partition.assignment.strategy` (a list starting with
  `RangeAssignor` is eager), `group.protocol`, `group.instance.id`.
- **Duplicates in the business data:** the same bet id paid twice, clustered at the times of
  rebalances in the consumer logs.

Connects to offset-commits (what is committed decides what a rebalance replays),
partitions-and-key-ordering (partitions are the unit a rebalance moves, and lag is per partition),
and idempotency-keys-and-deduplication (rebalances repeat work no listener fully prevents).

## Debrief

### Questions
1. A consumer pays records on its polling thread and commits every ten. A second instance joins
   the group. What happens to the payouts since the last commit, and at what point in the
   consumer's loop does the rebalance reach it?
2. Why is `onPartitionsRevoked` the place to commit, and why must the consumer also forget the
   revoked partitions afterwards?
3. What is the difference between partitions revoked and partitions lost, and why can't a
   consumer commit in `onPartitionsLost`?
4. A consumer's heartbeats are fine, yet it is removed from its group every few minutes and the
   same records are processed again and again. What is happening, and what are the two fixes and
   their costs?
5. With the default `partition.assignment.strategy`, what does a member that keeps its partitions
   go through when another member joins? What changes with `CooperativeStickyAssignor`, and with
   `group.protocol=consumer`?
6. What does `group.instance.id` change when one instance of a service restarts, and what does it
   cost when an instance never comes back?

### Lesson
What did this exercise teach you?

### Feedback
YYYY-MM-DD: how did the exercise feel (fair, difficult, inconsistent, ...)
