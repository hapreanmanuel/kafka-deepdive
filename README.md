# Kafka Deepdive

**What breaks when a casino platform runs on Kafka, and how do you find it and fix it?**

A casino platform's backend: player wallets, bets and game rounds, settlement, promotions, all
talking through Kafka topics. Each scenario starts from a symptom such a platform would see (a
win paid twice, a bet never settled, a deposit queue that stops moving), isolates the mechanism
behind it, and works through it in steps with given tests.

## Scope

- **Topics:** partitions and ordering, producer retries and idempotence, consumer groups and
  rebalances, offset commits, duplicate delivery and idempotent handlers, idempotency keys, the
  transactional outbox, Kafka transactions and exactly-once, retries and dead-letter topics
- **Tools:** Apache Kafka 4 in KRaft mode and PostgreSQL (both started by Testcontainers, so
  Docker must be running), plain `kafka-clients`, Spring Kafka where it is compared with them,
  JUnit 5
- **Not covered:** Kafka Streams, Kafka Connect and change data capture beyond a mention, schema
  registries, cluster operations, managed Kafka services

## Layout

- `kafka`: the shared Kafka container, and helpers for topics, committed offsets and consumer
  groups
- `database`: the shared PostgreSQL container and schema migrations
- `NN-name`: one module per scenario, with its own README
- `planned`: drafts of the scenarios still to build: lesson, planned steps, reader
- `docs`: background that spans scenarios

## Scenarios

1. [Partitions and key ordering](01-partitions-and-key-ordering/README.md): bets refused for
   "insufficient funds" right after a win, and wins rejected for bets "never placed".
2. [Offset commits](02-offset-commits/README.md): winning bets never paid after a crash, and bets
   paid twice after a deploy.
3. [Rebalances mid-batch](03-rebalances-mid-batch/README.md): wins paid twice after scaling out,
   and payouts stuck in a loop of rebalances on busy evenings.

Planned scenarios, in build order: [ROADMAP.md](ROADMAP.md). The questions this repository
answers: [QUESTIONS.md](QUESTIONS.md).

## Background

- [Kafka client code in a real service](docs/kafka-client-code.md): what production producer and
  consumer code looks like, and which code in a scenario is the service and which is test
  scaffolding
- [Test techniques](docs/test-techniques.md): the tools and tricks the tests use to force a
  failure on cue and measure it

## Running

```
./mvnw test
```

One scenario: `./mvnw test -pl 01-partitions-and-key-ordering -am`.
