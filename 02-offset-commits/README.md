# Offset commits

**After a crash of the settlement service, some players never got paid for their winning bets.
After the next deploy, other players were paid twice for the same bet. Both started when the
service was changed to pay bets faster.**

## Scope

- **Topics:** the committed offset, auto-commit, committing by hand (`commitSync`,
  `commitAsync`), committing on shutdown, at-least-once against at-most-once, committing when
  records finish out of order
- **Tools:** Kafka 4.1 (Testcontainers), plain `kafka-clients` (`KafkaConsumer`, `Admin`),
  JUnit 5, Mockito spies, Awaitility
- **Not covered:** rebalances and committing when partitions are taken away
  (rebalances-mid-batch), making a repeated payout harmless (idempotency-keys-and-deduplication),
  Kafka transactions (exactly-once-limits)

Background, other angles and real stories: [READER.md](READER.md).

## The problem

When a round ends, the game server publishes a **settled bet** to the `bet-settlements` topic:
the bet's id, the player, and the win (0 for a lost bet). The settlement service reads the topic
and pays each one: it records a payout in the payouts table, which credits the player. Each bet
must be paid exactly once. A bet never paid is a player who won and got nothing; a bet paid twice
is the casino's money gone.

The settlement service runs as one or more instances in a consumer group. Instances crash, and
every deploy stops the old version and starts the new one. Each time, the next instance has to
know where to pick up, and the only thing it has to go on is the position the group committed in
Kafka.

The service went through three versions, each meant to make payouts faster, and each with its
own way of committing that position. Each step of this scenario is one of them.

## Terms

- **Offset:** a record's position in its partition: 0, 1, 2, and so on.
- **Consumer group:** consumers sharing a `group.id` split a topic's partitions among them. If one
  stops, its partitions go to another member, or to the next consumer that joins.
- **Position:** inside a running consumer, the offset of the next record `poll()` will return in
  each partition. It moves forward as soon as `poll()` returns records, whether or not anything
  has been done with them. It lives only in that consumer's memory.
- **Committed offset:** the position a group has saved in Kafka, per partition, for whoever reads
  that partition next. It means "every record before this offset is done": the committed offset
  is the offset of the *next* record to read, not of the last one done. A consumer that takes over
  a partition starts reading there; a partition with no committed offset starts where
  `auto.offset.reset` says (`earliest` here: the first record).
- **Commit:** saving the position. Kafka stores the group's committed offsets in an internal topic
  (`__consumer_offsets`).
- **Auto-commit:** `enable.auto.commit=true`, the default. The consumer commits by itself, during
  `poll()` and on `close()`, the offsets of the records the previous `poll()` returned, at most
  every `auto.commit.interval.ms` (5 seconds by default). That is why the `KafkaConsumer`
  Javadoc warns that everything a `poll()` returns must be consumed before the next call, or
  before closing the consumer.
- **Crash, deploy:** a crash ends the process at once: nothing more is written to Kafka or the
  database, no shutdown code runs. A deploy stops the process cleanly: shutdown code runs, the
  consumer is closed, then the new version starts.
- **At most once, at least once:** commit before the work is done, and a crash loses the records
  in between: each is processed at most once. Commit after the work is done, and a crash
  processes the records in between again: each is processed at least once.

## What you write

The code under test is in `src/main`, in package `deepdive.settlement`. Each step has its own
version of the settlement service's consumer, in `messaging`, so fixing one step doesn't change
what the next one starts from:

- `WorkerSettlementConsumer` (step 1): pays each bet on a worker thread, auto-commit on.
- `BatchCommitSettlementConsumer` (step 2): pays each bet on the polling thread and commits every
  ten payouts.
- `LaneSettlementConsumer` (step 3): pays bets in per-player lanes and commits after every poll.

Each one is created from a `KafkaConsumer` built with its own `settings(...)`, so a change to a
consumer's settings belongs in that method.

Given and correct, not to change: `service/SettlementService` (pays every settlement it is given,
twice if given twice), `repository/PayoutRepository` (the payouts table, kept in memory, shared by
every instance the way a database would be), `messaging/PlayerLanes` (the per-key lanes from
partitions-and-key-ordering), the `model` and the JSON serializer and deserializer.

## How the tests work

Every test creates its own topic and group on a Kafka broker that Testcontainers starts in
Docker, once per test run. Each topic has one partition, so "the committed offset" is a single
number, which the test reads from outside through `Admin`, the way an operator would.

The tests run an instance of the service, stop it the way production would (a crash or a deploy),
start a new instance in the same group on the same payouts table, and count what was paid:

- **A crash.** The test wraps the instance's consumer in a proxy. When the crash happens, every
  later call to it fails, commits included, and `close()` does nothing: the poll loop dies, nothing
  more is committed, no shutdown code reaches Kafka. The consumer leaves the group without committing, as the broker would remove a dead
  consumer once its session times out, only faster. The `SettlementService` is a Mockito
  **spy**: every call runs the real method, except that the test makes payouts slow where it needs
  a race, and makes payouts after the crash do nothing, since the process that would have made them
  is gone.
- **A deploy.** The test calls the service's own `close()`, as a shutdown would, and starts a new
  instance.

Each test logs the payouts made before the crash or deploy, the committed offset at that moment,
and after the restart the bets never paid and the bets paid twice.

Everything in `src/test` (the crash proxy, the spies, reading committed offsets through `Admin`)
is test scaffolding: techniques to force a failure on cue and measure it, not patterns for the
service. The service is `src/main`. [Test techniques](../docs/test-techniques.md) explains each
of them.

## Steps

Who commits the position, then when, then which offset:

1. Auto-commit saves what was read, not what was paid: take control of when the position is saved.
2. A position kept only in memory is lost on every deploy unless shutdown saves it; a crash still
   repeats the payouts since the last commit, the price of at-least-once.
3. With payouts finishing out of order, the offset to commit is the first one still unfinished.

Once the tests pass, the Debrief at the end asks what the scenario taught.

### Step 1: auto-commit saves what was read

**Lesson:** auto-commit commits what `poll()` returned, not what was processed; once records are
handed to another thread, the committed offset can get ahead of the work, and a crash loses
whatever was in between.

**Goal:** a crash never leaves a bet unpaid. The group's committed offset must never pass a bet
that isn't paid yet.

**The picture:** the positions involved in one partition, at the moment of the crash.

```
partition 0:  [ b01 | b02 | ... | b10 | b11 | ... | b20 ]
                                       ^                 ^
                     paid up to here --+                 +-- position: poll() returned all 20
                     (payouts table)                         and auto-commit saved it: 20

worker queue: b11 ... b20, waiting for the database
```

`poll()` returned all 20 records at once and the worker queued them. Auto-commit, a second later
inside the next `poll()`, committed 20: everything `poll()` had returned. The process died after
the 10th payout. The new instance asked the group where to start, got 20, and the queued ten were
never paid.

Kafka keeps the committed offset; the payouts table keeps what was paid. Nothing ties the two
together except when the consumer chooses to commit. Two ways to tie them:

- Pay on the polling thread, before the next `poll()`. Auto-commit then only ever commits records
  already paid: that is at-least-once, as the [reader](READER.md#how-auto-commit-works) explains.
- Turn auto-commit off (`enable.auto.commit=false`) and commit by hand once the bets are paid.
  `commitSync()` without arguments commits the current position, everything the last `poll()`
  returned, so it is right only once all of those are paid.

Either is a fix, and the test passes with both. The given code keeps payouts off the polling
thread so that polling never waits for the database; deciding whether that is worth keeping is
part of the step. Keeping the worker means the polling thread has to know which payouts the worker
has finished before it commits. Dropping it means removing the worker and its wait in `close()`
too.

**Look at:** `WorkerSettlementConsumer.settings` (`enable.auto.commit`,
`auto.commit.interval.ms`), the loop in `run`, `Consumer.commitSync()`, and the committed offset
the test logs at the crash.

**Test:** `Step1AutoCommitTest`. 20 settled bets, payouts taking 200 ms each, the process killed
after the 10th payout; a new instance then runs until the group has committed all 20. Every bet
must be paid. Some may be paid twice: the test logs how many, and step 2 is about that count.

### Step 2: a deploy loses the position kept in memory

**Lesson:** a consumer that commits every N records keeps the newest part of its progress only in
memory; a clean shutdown must commit it, or every deploy repeats it. A crash still repeats up to N
records, which is the price of at-least-once.

**Goal:** a deploy never pays a bet twice. When the service is stopped cleanly, everything it has
paid is committed before the consumer closes.

**The picture:** the paid position, in memory, runs ahead of the committed offset between commits.

```
partition 0:  [ b01 ... b10 | b11 ... b20 | b21 ... b25 ]
                            ^             ^             ^
                            commit        commit        paid, in memory only (25)
                                          (20)
```

The consumer keeps, per partition, the offset after the last bet paid (`paid`), and commits it
every ten payouts with `commitAsync`, which sends the commit and doesn't wait for the broker's
answer. `paid` always holds the right offsets to commit: the last bet paid, plus one. Stopping the
service goes like this: `close()` calls `consumer.wakeup()`; the polling thread's next call into
the consumer (here, the next `poll()`, after the current batch is paid) throws a
`WakeupException`; the loop ends, and the `finally` closes the consumer. Nothing on that path
commits `paid`, so it is thrown away: the group still says 20, and the new version pays 21 to 25
again.

Two calls commit by hand, and the [reader](READER.md#committing-by-hand) explains why they differ:

- `commitAsync(offsets, callback)` returns at once and doesn't retry a failed commit, since a
  retry could overwrite a newer commit that succeeded meanwhile. Good inside the loop: the next
  commit covers a failed one.
- `commitSync(offsets)` waits for the broker and retries until the commit succeeds or fails for
  good. Right at shutdown: nothing comes after it to cover a failure.

`close()` is called from another thread, and a `KafkaConsumer` may only be used by the thread
that runs its poll loop: `wakeup()` is the one call that is safe from elsewhere. Shutdown work on
the consumer therefore belongs on the polling thread, after the `WakeupException`.

**Look at:** `run` and `close` in `BatchCommitSettlementConsumer`, the `paid` map,
`Consumer.commitAsync(Map, OffsetCommitCallback)`, `Consumer.commitSync(Map)`,
`Consumer.wakeup()`, and the committed offset the test logs after the deploy.

**Test:** `Step2CommitOnShutdownTest`. The first test pays 25 bets, deploys, and pays one more on
the new version: no bet may be paid twice, and the group must end at offset 26. The second kills
the process after the 15th payout and restarts: no bet may be left unpaid. It passes on the given
code, whose commits inside the loop already never pass a payout; it stays green only if the
shutdown fix doesn't commit beyond what is paid. It logs the bets paid
twice: the ones after the last commit. No commit timing removes them, since a crash can come
between any payout and the commit after it. Committing after every payout makes the window one
payout wide, not zero. Making a repeated payout harmless is idempotency-keys-and-deduplication.

### Step 3: payouts finishing out of order

**Lesson:** a committed offset promises that every record before it is done; when records finish
out of order, the offset to commit is the first one still unfinished (the **contiguous
watermark**), never the highest one finished.

**Goal:** the group never commits past a payout that is still running, and commits up to it as
soon as everything before it is paid. The given code commits the highest finished offset plus
one.

**The picture:** one partition, two players, paid in separate lanes.

```
offset:      0    1    2    3    4    5    6    7    8    9
player:      m    m    m    m    m    W    m    m    m    m      (m = player-minnow, W = player-whale)
status:      done done done done done RUN  done done done done
                                      ^                        ^
                         contiguous watermark (5):         highest finished + 1 (10):
                         0-4 done, 5 still running         what the given code commits
```

The high roller's payout at offset 5 is slow; the other player's lane pays 6 to 9 meanwhile. The
given code commits 10. If the process dies now, the next instance starts at 10 and offset 5 is
never paid. Committing 5 instead means a restart pays 5 again, and 6 to 9 a second time: the same
at-least-once price as step 2.

What the consumer has to know, per partition, is which offsets are still running. The polling
thread knows when a record is handed to a lane, so it records the offset as in flight just before
handing it over; the lane knows when the payout is done, so it removes the offset afterwards. A
sorted set of offsets in flight, safe for several threads (`ConcurrentSkipListSet`), gives the
lowest one at any moment: that is the offset to commit. With nothing in flight, it is the last
offset handed out, plus one, so the polling thread also keeps that per partition.

Two threads now share each set, which brings two traps:

- Keep a partition's set in the map once created, even when it is empty. If a lane removed an
  empty set, the polling thread could add the next offset to the set it had just looked up, which
  is no longer in the map, and that offset would never be tracked.
- A lane can empty the set at any moment, even between two calls on it, so read the lowest entry
  in a single call that leaves it in the set and returns `null` for an empty set rather than
  throwing. Collection method names say whether they remove: `poll` takes the element out, `peek`
  and `first` only look; the interface's Javadoc gives the full contract.

The rest of the commit path is given and stays: `commitProgress` runs after every `poll()`, empty
ones included, so a payout that finishes is committed within about 100 ms; the shutdown path waits
for the lanes and commits `offsetsToCommit()` with `commitSync`. Both call `offsetsToCommit`, so
that and the tracking it reads are where the change goes.

**Look at:** `LaneSettlementConsumer`: `run`, where records go to the lanes,
`offsetsToCommit`, `ConsumerRecord.offset()`, `OffsetAndMetadata`, `Consumer.commitAsync`, and
`java.util.concurrent.ConcurrentSkipListSet`. The test logs the committed offset while offset 5
is still running.

**Test:** `Step3OutOfOrderCommitsTest`. Ten bets: the other player's at offsets 0-4 and 6-9, the
high roller's at 5. The first test kills the process while the high roller's payout runs, after
the others are paid, and restarts: the high roller must be paid. The second holds that payout
while the others finish: the group's committed offset must be 5, and must reach 10 once it is
paid.

## In a real service

The service code here takes shortcuts that aren't the lesson. A production settlement service
would differ like this (more in [Kafka client code in a real service](../docs/kafka-client-code.md)):

- **Payouts in memory.** `PayoutRepository` stands for a database table. With a real database, the
  payout and a record of which bet it was for go in one transaction, and a unique constraint on
  the bet id turns a repeated payout into a no-op (idempotency-keys-and-deduplication).
- **One partition, no rebalances.** The tests use one partition and one instance at a time. A real
  group moves partitions between instances while they run, and a consumer has to commit what it
  finished, and stop working on a partition, when it is taken away (rebalances-mid-batch). The
  step 3 consumer would also have to forget its in-flight offsets for a partition it no longer
  owns.
- **Errors in a payout.** A payout that throws is not handled here. In the step 3 consumer it
  would stay "in flight" forever and hold the committed offset back: real services retry, then
  park the record (retries-and-dead-letter-topics).
- **Defaults left implicit.** `client.id`, session and poll timeouts aren't stated; a real service
  sets the ones its behaviour depends on, and takes them from configuration.
- **Shutdown.** A real service calls the consumer's shutdown from a JVM shutdown hook or its
  framework's lifecycle, and bounds how long it waits for work in progress.

## Running

```
./mvnw test -pl 02-offset-commits -am
```

One step: add `-Dtest=Step1AutoCommitTest -Dsurefire.failIfNoSpecifiedTests=false`.

## Sources

- [`KafkaConsumer` Javadoc](https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html):
  offsets and consumer position, automatic offset committing, manual offset control (the
  committed offset is the next record to read), multi-threaded processing and `wakeup()`
- [`KafkaConsumer.commitAsync` Javadoc](https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html#commitAsync(java.util.Map,org.apache.kafka.clients.consumer.OffsetCommitCallback)):
  errors go to the callback, and commits are sent in the order of the calls
- Gwen Shapira, Todd Palino, Rajini Sivaram, Krit Petty, *Kafka: The Definitive Guide*, 2nd
  edition (O'Reilly, 2021), chapter 4, "Commits and Offsets": why `commitAsync` doesn't retry,
  and combining it with `commitSync` on shutdown
- [Kafka documentation: consumer configs](https://kafka.apache.org/documentation/#consumerconfigs)
  (`enable.auto.commit`, `auto.commit.interval.ms`, `auto.offset.reset`)
- [Kafka documentation: message delivery semantics](https://kafka.apache.org/documentation/#semantics)
- [`ConcurrentSkipListSet` Javadoc](https://docs.oracle.com/en/java/javase/21/docs/api/java.base/java/util/concurrent/ConcurrentSkipListSet.html)

## Investigation path

Symptoms like these (work lost or repeated around a crash, a deploy or a rebalance) call for:

- **The group's committed offsets against what was processed:** `kafka-consumer-groups.sh
  --describe --group <group>` shows the committed offset and lag per partition; compare it with
  the last record the service's own logs or database say it finished.
- **The consumer's commit settings:** `enable.auto.commit` (on by default), and where in the code
  any manual commit happens relative to the work.
- **The threading between `poll()` and the work:** any hand-off to another thread decides what a
  commit can claim.
- **Shutdown:** whether the shutdown path commits, and whether it runs at all (a killed pod skips
  it).
- **Duplicates in the business data:** the same bet id paid twice, clustered around deploy or
  restart times, points at commits; spread evenly, at the producer or the handler.

Connects to partitions-and-key-ordering (the lanes whose out-of-order finish step 3 handles),
rebalances-mid-batch (losing a partition is the other moment a commit matters), and
idempotency-keys-and-deduplication (making the repeats of at-least-once harmless).

## Debrief

### Questions
1. A consumer with auto-commit on hands each record to a worker thread and returns to `poll()`.
   The process is killed while the worker still has records queued. What happens to them, and
   why?
// TODO
2. With auto-commit on and every record processed on the polling thread before the next `poll()`,
   which guarantee do you get, at most once or at least once? Why?
3. A consumer commits every ten records with `commitAsync` and does nothing special on shutdown.
   What does every deploy do, and where does the fix go?
4. Why doesn't `commitAsync` retry a failed commit, and why is `commitSync` used at shutdown?
5. A consumer processes one partition in parallel lanes. Offsets 0-4 and 6-9 are done, offset 5 is
   still running. Which offset should it commit, and what does a crash at that moment cost?
6. Why can't any commit strategy alone make a crash cost nothing?

### Lesson
What did this exercise teach you?

The basics of offset committing from the consumer side

### Feedback
YYYY-MM-DD: how did the exercise feel (fair, difficult, inconsistent, ...)

2026-12-07: I liked how it offered multiple correct solutions and allowed the developer to decide which one he wants to use,
and the fact that it contains everything needed to solve the exercise. It shows some real flaws which are easy to miss when looking at code,
and some interesting testing techniques
