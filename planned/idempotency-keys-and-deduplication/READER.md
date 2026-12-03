# Doing it once when it arrives twice

## Why duplicates can't be prevented, only absorbed

A request that times out may have failed before the server saw it, failed during, or succeeded
with the reply lost. The client can't tell these apart, so a correct client retries, and a correct
server must make a repeat harmless. The same holds for messaging: at-least-once delivery is what
every practical broker offers end to end, so the receiver decides what a duplicate does.

**Idempotent** means applying an operation twice leaves the same state as applying it once.
"Set balance to 30" is idempotent; "add 10" isn't, unless it carries an identity that lets the
receiver recognise the repeat.

## Idempotency keys at the API

The client generates a unique key per operation (not per attempt) and sends it with every retry,
for example in an `Idempotency-Key` HTTP header. The server:

- stores the key, the request's fingerprint, and the result, in the same transaction as the
  effect;
- on a repeat with the same key and request, returns the stored result without doing it again;
- on a repeat with the same key and a different request, refuses it;
- while the first attempt is still running, makes the second wait or answer with a conflict;
- expires keys after a retention period.

Stripe made this pattern widely known; the IETF HTTP API working group has a draft standard for
the header.

## Deduplication in the consumer

- **Processed-events table:** the event id goes into a table with a unique constraint, in the same
  database transaction as the business write. A duplicate fails the insert and is skipped. Simple
  and exact; the table needs pruning.
- **Natural idempotency:** design the write so repeating it changes nothing (an upsert keyed by
  bet id, a state transition that only applies from the expected state).
- **Offsets in the database:** store the consumed offset in the same transaction as the result and
  seek to it on start. Exact for one consumer of one source, harder to evolve.

A check-then-insert ("if not processed, process") without a constraint is a race: two attempts can
both pass the check. The database constraint is what makes it correct.

## The receiver's side: webhooks

Stripe's webhooks are at-least-once delivery from a company that moves money, and its
documentation says what that means for the receiver:

- events are retried for up to three days in live mode, with exponential backoff, until the
  endpoint answers with a 2xx status;
- events are not guaranteed to arrive in the order they were generated;
- the receiver deduplicates on the event id, and can get two different events describing the same
  change, so it also checks the object id and event type;
- the event's creation time has one-second resolution and is not a reliable ordering or
  "already processed" check;
- the endpoint answers quickly and processes asynchronously, so slow work doesn't cause retries.

The same rules apply to any Kafka consumer: redelivery, no order across keys, dedupe on an id.

## What Kafka does and doesn't deduplicate

The idempotent producer removes duplicates caused by its own retries, per partition, within one
producer session. Kafka transactions make consume-process-produce exact within Kafka. Neither
knows about a client's HTTP retry, a second producer instance sending the same business event, or
a database write: those need keys the application owns.

## Key points

- Retries and redeliveries will happen; make the second attempt harmless.
- One key per operation, stored atomically with the effect, enforced by a unique constraint.
- The same pattern at the API (client retries) and in consumers (redelivery).

## Sources

- [Stripe: Designing robust and predictable APIs with idempotency (2017)](https://stripe.com/blog/idempotency)
- [Brandur Leach: Implementing Stripe-like idempotency keys in Postgres](https://brandur.org/idempotency-keys)
- [IETF draft: The Idempotency-Key HTTP Header Field](https://datatracker.ietf.org/doc/draft-ietf-httpapi-idempotency-key-header/)
- [Stripe API reference: idempotent requests](https://docs.stripe.com/api/idempotent_requests)
- [Stripe: Receive Stripe events in your webhook endpoint](https://docs.stripe.com/webhooks)
- [PostgreSQL documentation: INSERT ... ON CONFLICT](https://www.postgresql.org/docs/current/sql-insert.html#SQL-ON-CONFLICT)
