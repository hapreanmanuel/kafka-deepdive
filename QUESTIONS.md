# Questions

Each answered out loud, without notes, including what fails and how it shows.

## Producing

1. A wallet service publishes each player's bets and wins to a topic. How does Kafka keep one
   player's events in order, and what breaks that order: a missing key, a key on the wrong id,
   adding partitions to the topic?
2. A producer retries a send after a timeout. Can the record end up written twice or out of
   order, and what does the idempotent producer guarantee, and not guarantee?

## Consuming

3. Should a consumer commit the offset before or after processing a record? What does each
   choice cost when processing fails or the consumer crashes?
4. What does `enable.auto.commit` actually commit, and when, and how can it lose or duplicate
   records?
5. A consumer group rebalances while one consumer is halfway through a batch. What happens to
   the records it was processing, and how do you avoid processing them twice?
6. A consumer takes longer than usual to process one batch, and the group starts rebalancing
   over and over. Why, and how do you fix it?
7. What do eager and cooperative rebalancing each do to the consumers that keep their
   partitions, and what does static membership add?
8. How do you see that a consumer group is falling behind, and what do you check first?

## Duplicates and idempotency

9. A consumer writes a win to the database and crashes before committing the offset. What
   happens after restart, and how does an idempotent handler make it harmless?
10. A client retries "debit 10" after a timeout. How do idempotency keys stop the player being
    charged twice, including when both requests arrive at the same moment?

## Kafka and the database

11. A service saves a bet and then publishes a "bet placed" event. What can go wrong, what does
    the transactional outbox solve, and what does it still not guarantee?
12. What does Kafka's exactly-once actually guarantee, and where does it stop?
13. What is a zombie producer, and how does a transactional id fence it off?

## Failures and frameworks

14. One record in a partition can't be processed. What happens to the records behind it, and
    what are the options: retry, skip, dead-letter topic, retry topics? What does each cost?
15. A consumer moves from plain `kafka-clients` to Spring Kafka. What does Spring now decide
    about commits and errors, and which of its defaults can lose a record?
