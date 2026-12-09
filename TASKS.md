# Kafka Deepdive: tasks

Local working notes. The scenario plan is `ROADMAP.md`; built scenarios are in the README; the
target questions are in `QUESTIONS.md`.

## Setup

- Java 21, as in ticket-day.
- Docker must be running for the tests. Docker's data lives on `D:` (the HDD), so container
  start-up time matters: keep one Kafka container per test run, shared across test classes.

## Now

- Current: 03-rebalances-mid-batch, prepared and verified, for Manu to commit on `main` ("Add 03
  rebalances-mid-batch") and solve. Next on the roadmap: idempotency-keys-and-deduplication.
- Drill candidates from 03:
  - A consumer group's member pays records on its polling thread and commits every ten. A second
    member joins. When does the rebalance reach the first member's code, what happens to the
    records it paid since its last commit, and what does a `ConsumerRebalanceListener` do about it?
  - A consumer's heartbeats are fine, yet it keeps being removed from its group and the same
    records are processed again and again. What is happening, and what do `max.poll.records` and
    `max.poll.interval.ms` each change?
  - What do eager and cooperative rebalancing each do to a member that keeps its partitions when
    another member joins? Which is the default with the classic protocol, and why?
  - What does static membership (`group.instance.id`) change when one instance of a service is
    restarted, and what does it cost if the instance never comes back?
- Open: GitHub remote or local only (local for now).
- Drill candidates from 01:
  - A topic has three partitions and its records are keyed by player id. What does a consumer
    group guarantee about the order of one player's events, and about two different players'
    events?
  - A keyed topic goes from three partitions to six while consumers are behind. Where do a
    player's new records go, what happens to their old ones, and what can a consumer then
    process out of order? Why doesn't every producer switch at the same moment?
  - A consumer hands every polled record to a fixed thread pool to go faster. What breaks, and
    how do you process in parallel without breaking per-key order?
  - What does the idempotent producer protect against, and what doesn't it?

## Session log

- 2026-12-02: repository set up from ticket-day's model: CLAUDE.md, README, ROADMAP, QUESTIONS,
  TASKS; `git init` on `main`. Roadmap agreed: core
  of 8, left-out topics listed. From SoloClaudeStyle: claims name their source, a blind subagent
  writes the reference solution, fix the source when stuck.
- 2026-12-02: folder renamed to `kafka-deepdive`; ticket-day keeps its own outbox scenario. Each
  scenario gets a READER.md (angles, real stories, sources). `kafka` harness (apache/kafka:4.1.1,
  KRaft, tmpfs) and 01-partitions-and-key-ordering prepared: steps replay partitions in every
  order (key choice, scale-out guarded by lag), step 3 runs the real consumer with a spied
  wallet. Verified: as shipped 4 red, 1 green; blind Sonnet reference all green, after its gap
  list fixed the README; wrong solutions (bet-id keys, "no active members" guard, sequential
  loop, invokeAll per batch) each fail. Found on the way: a running producer keeps sending to
  the old partition count until its metadata refresh, and Mockito's inline spies keep
  `synchronized`, so WalletService locks on a private object.
- 2026-12-03: drafts for the seven remaining core scenarios in `planned/` (lesson, planned steps,
  reader with sources); no code, not built or verified. Five outside references reviewed and
  added to the readers (kloia, Azure Service Bus sessions, Stripe webhooks, InfoQ Go pipeline,
  DynamoDB Streams); offset-commits gains a step on committing when records finish out of order.
- 2026-12-04: `docs/kafka-client-code.md` (production producer and consumer code, service versus
  test scaffolding); CLAUDE.md rule that `src/main` follows it and READMEs get an "In a real
  service" section; 01's README gets that section. 01's code left as is while Manu solves it; the
  rule applies from offset-commits on. `docs/test-techniques.md` explains the tests' tools.
- 2026-12-04: 01 solved up to step 2 by Manu, who needed step-by-step hints there: step 2 now opens
  with its goal and a sketch of committed versus end offsets, and gets a third test (a partition
  the group never committed in) that the first solution missed; verified on the reference and on
  that solution. CLAUDE.md: goal first, mental model before APIs, test names that don't mislead.
- 2026-12-04: 01 solved and committed by Manu; scenario READMEs end with a Debrief (questions,
  lesson, dated feedback). 02-offset-commits built from its draft with three steps (auto-commit
  with a worker, commit on shutdown, contiguous watermark); the commitSync/commitAsync step was
  dropped as untestable and folded into step 2. Each step has its own consumer class. Crashes are
  a `Consumer` proxy that leaves the group without committing. Verified: as shipped 4 red (step
  2's crash test green by design); blind Sonnet reference all green after its gap list sharpened
  steps 1-3; wrong solutions (commitSync after handing to the worker, committing from `close()`,
  watermark without +1, committing only when idle) each fail; auto-commit with payouts on the
  polling thread passes step 1, as the README says.
- 2026-12-07: 02 solved by Manu (step 1 with auto-commit off and a commit after the batch). Step
  2's README now says its crash test passes as shipped; step 3's README names the two threading
  traps (keep the empty set in the map, read the lowest offset in one non-removing call) after
  Manu fell into both. Riddle-style hints worked; the README holding everything was what Manu
  valued most. Branches: `main` holds the exercises, `solved` follows it with Manu's solutions.
- 2026-12-07: 03-rebalances-mid-batch built from its draft, after challenging it: a plain poll
  loop is never revoked mid-batch (callbacks run inside `poll()`), so step 1 starts from 02's
  commit-every-ten consumer; commit on revoke plus forget revoked partitions, each with its own
  test. Step 2: `max.poll.records` against a 2 s poll interval pinned by the test. Step 3 (one
  step, two tests, as Manu chose): cooperative (classic assignor or `group.protocol=consumer`,
  either passes) and static membership. Verified: as shipped 5 red; eager revokes kept partitions
  and resets their position, evicted members get `onPartitionsLost` and `CommitFailedException`.
  Blind Sonnet reference all green; its gap list sharpened step 2 (only the interval is
  overridden) and step 3 (no listener needed, static works with both protocols). Wrong solutions
  (commit without forgetting, forgetting without commit, 50 records per poll, raising the
  interval, cooperative only, static only, Range-first assignor list, one shared instance id,
  consumer protocol without static) each fail; the last passed until the restart gap went to 8 s
  (the consumer protocol's 5 s heartbeat). `commitAsync` on revoke passes the tests. Draft
  `planned/rebalances-mid-batch/` left for Manu to delete with the commit.
