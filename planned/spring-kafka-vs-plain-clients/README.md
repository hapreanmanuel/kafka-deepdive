# Spring Kafka vs plain clients

**The settlement consumer was moved to Spring Kafka. Since then, settlements that fail disappear
without a trace, and a deploy replayed an hour of bets.**

## Lesson

Spring Kafka runs the poll loop for you in a listener container and makes the decisions earlier
scenarios made by hand: when offsets are committed (`AckMode`), what happens when a listener throws
(`DefaultErrorHandler`), whether failures go to a dead-letter topic, how transactions are tied in.
Its defaults are sensible but not neutral, and knowing which plain-client behaviour each one
replaces is what makes a Spring consumer debuggable.

## Steps

The thread: the same settlement consumer as before, and each Spring default compared with the
plain client it replaces.

1. **Errors.** The listener throws; Spring retries a few times, then logs and skips the record. Fix:
   a `DeadLetterPublishingRecoverer` and a backoff, configured on purpose.
2. **Commits.** The container commits after each batch of records returned by a poll (`AckMode.BATCH`,
   the default) or after each record (`RECORD`), or when the listener acknowledges (`MANUAL`). The
   test shows what each replays after a crash, against offset-commits.
3. **Transactions and the database.** `@Transactional` on a listener and the Kafka transaction are
   two transactions, not one; the test shows the window, against transactional-outbox and
   exactly-once-limits.

## Tools

Spring Boot with Spring for Apache Kafka (`@KafkaListener`, `ConcurrentKafkaListenerContainerFactory`,
`DefaultErrorHandler`, `DeadLetterPublishingRecoverer`), Kafka and PostgreSQL (Testcontainers).

## Connects to

Every earlier scenario: each Spring setting here answers a question one of them answered by hand.
