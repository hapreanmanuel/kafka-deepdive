# Test techniques

The tools and tricks the scenarios' tests use to make a failure happen on cue and measure it.
They are test techniques: useful in any integration test suite, never patterns for the service
itself.

## A real broker per test run

- **Testcontainers** starts a Kafka broker in Docker from a fixed image (`DeepdiveKafka` in the
  `kafka` module). The container is started in a static initializer, so the first test class that
  touches it starts it and every other class in the JVM reuses it. Testcontainers' cleanup
  container (Ryuk) removes it when the JVM exits.
- **Unique names per test.** Every test creates its own topic and consumer group
  (`DeepdiveKafka.uniqueName`), so tests never see each other's records or offsets, and there is
  nothing to clean up between them.
- **Short timeouts set in the test.** Where a scenario depends on session or poll timeouts, the
  test sets them low explicitly, so a rebalance takes seconds, not minutes.

## Reading a topic without a group

`TopicReplay.read` uses a consumer with **`assign()`** instead of `subscribe()`: it takes the
partitions it names directly, with no consumer group, no rebalance and no committed offsets. It
then **`seekToBeginning`**, asks for each partition's **`endOffsets`**, and polls until its position
reaches them. That reads exactly what is in the topic at that moment, partition by partition.

## Playing every order a group could produce

Kafka only promises order within a partition; a consumer group may process partitions in any
interleaving. Instead of hoping a real group hits the bad interleaving, `TopicReplay.everyOrder`
replays the partitions one after another into a fresh `WalletService`, in **every permutation**
(3 partitions: 6 orders; 6 partitions: 720). If any order produces a rejection, a real group can
eventually produce it too. This turns a timing-dependent bug into a deterministic test.

## Setting a group's position by hand

To stand for "the wallet is behind" or "the wallet has caught up" without running a consumer, the
test writes the group's committed offsets directly: `Admin.listOffsets` (with
`OffsetSpec.earliest()` or `latest()`) finds the first or last offset of each partition, and
`Admin.alterConsumerGroupOffsets` commits them for the group. This works only while the group has
no active members.

## Making a race happen on cue

- **Mockito spy.** `spy(new WalletService())` wraps a real object: every call runs the real method
  unless the test says otherwise. `doAnswer(call -> { Thread.sleep(1000); return
  call.callRealMethod(); }).when(wallet).apply(argThat(...))` makes chosen calls slow first, the
  way a busy database would, and then runs the real code. The production code needs no hooks.
- **Watch out for `synchronized`.** Mockito 5's default (inline) mock maker keeps a method's
  `synchronized` modifier, so a delay added to a synchronized method runs while holding its lock and
  blocks every other thread. `WalletService` locks on a private object inside its methods for
  that reason.
- **`CountDownLatch`.** The spy counts a latch down when the slow call starts, so the test knows the
  exact moment to begin measuring.

## Running the code under test in the background

- **A consumer on its own thread.** Step tests submit the `WalletConsumer` (a `Runnable`) to a
  single-thread executor, and stop it in a try-with-resources `close()`: `wakeup()` makes its
  `poll()` throw, the loop ends, the consumer closes.
- **Awaitility.** `await().atMost(Duration.ofSeconds(30)).until(() -> wallet.appliedCount() == 4)`
  polls a condition until it holds or the time runs out. Asynchronous work gets a generous upper
  bound instead of a fixed sleep.
- **Wide margins.** Where time is part of the assertion, the gap is large (a five-second delay
  against a two-second limit), so a slow machine doesn't make the test flaky.

## Crashes and deploys

- **A crash, through a proxy.** A killed process runs no shutdown code and sends nothing more.
  `Crash.wrap` (offset-commits) puts the consumer behind a `java.lang.reflect.Proxy` that
  implements the `Consumer` interface and forwards every call to the real consumer. After
  `crash.now()`, every call fails instead, except `wakeup()` and `close()`, which do nothing. The
  service's poll loop dies on its next call, and nothing more is committed. A proxy works here
  because the service takes a `Consumer` interface, not a `KafkaConsumer`.
- **Leaving the group without committing.** A dead consumer stays in its group until its session
  times out (45 seconds by default), which would make every restart slow. So the proxy, on the
  polling thread's first call after the crash, closes the real consumer: closing leaves the group
  at once. With auto-commit on, closing also commits the position, so the proxy first moves the
  position back to the committed offsets (`committed()`, then `seek()`), and that commit changes
  nothing.
- **Work after the crash.** Threads the service started keep running after the proxy stops the
  poll loop. The spied `SettlementService` makes every payout after the crash do nothing, the way
  a killed process makes no more database writes.
- **A deploy.** The test calls the service's own `close()` and waits for its thread to end: the
  shutdown path a real deploy runs.
- **A database that outlives the process.** Every instance in a test gets its own
  `SettlementService` but the same `PayoutRepository`, so what one instance paid is still there
  for the next.
- **Reading what the group committed.** `Admin.listConsumerGroupOffsets` reads the committed
  offsets from outside the group, the way `kafka-consumer-groups.sh --describe` does, without
  joining it.
- **Waiting for the restart to finish.** "The group has committed the end of the partition", or a
  marker record published after the restart has been processed, says the new instance is done:
  on a single partition, records are processed in order, so everything before the marker came
  first.

## Rebalances

- **Publishing to a chosen partition.** `new ProducerRecord<>(topic, partition, key, value)`
  names the partition instead of letting the key pick it, so the test knows which instance owns
  which bets once the group has split the partitions (rebalances-mid-batch).
- **Watching rebalances from outside the service.** `WatchedConsumer.wrap` puts the consumer behind
  a `java.lang.reflect.Proxy`, like the crash proxy. When the service calls `subscribe`, the proxy
  subscribes the real consumer with a rebalance listener of its own, which records every callback
  (revoked, assigned, lost, with the partitions) and then calls the service's own listener, if
  any. The test reads which partitions an instance owns, what was taken from it, and how many
  rebalances it went through, without any hook in the service.
- **Forcing a rebalance.** Starting a second instance in the same group makes the group hand its
  partitions out again; closing one (a clean leave) does the same. With the broker's
  `group.initial.rebalance.delay.ms` at 0, this takes well under a second.
- **Scaling time down.** Where the lesson is a timeout, the test sets it far below production
  (`max.poll.interval.ms` of 2 seconds instead of 5 minutes) on top of the service's own settings,
  and slows the work with a spy, so the ratio between the two matches production while the test
  runs in seconds.

## Reading a test

- **Given / When / Then** comments mark setup, the action under test, and the checks.
- **Failure messages** state the damage in business terms and hint where to look, without naming
  the fix.
- **Every test logs what it measured,** passing or not: partitions per player, orders replayed,
  rejections, how long a player waited. Read the log even when the test is green.

## Sources

- [Testcontainers: Kafka module](https://java.testcontainers.org/modules/kafka/),
  [singleton containers](https://java.testcontainers.org/test_framework_integration/manual_lifecycle_control/#singleton-containers)
- [`KafkaConsumer` Javadoc: manual partition assignment, `seek`, `endOffsets`](https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html)
- [`Admin` Javadoc: `listOffsets`, `alterConsumerGroupOffsets`](https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/admin/Admin.html)
- [`java.lang.reflect.Proxy` Javadoc](https://docs.oracle.com/en/java/javase/21/docs/api/java.base/java/lang/reflect/Proxy.html)
- [Mockito: spying on real objects](https://javadoc.io/doc/org.mockito/mockito-core/latest/org.mockito/org/mockito/Mockito.html#spy)
- [Awaitility usage](https://github.com/awaitility/awaitility/wiki/Usage)
