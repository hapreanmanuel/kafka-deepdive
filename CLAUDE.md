# Kafka Deepdive

Kafka scenarios on a casino platform's backend: player wallets, bets, game rounds, promotions.
Each scenario starts from a symptom a real platform would see, isolates the mechanism behind it,
and leaves a small sample behind. Manu works through them to learn how Kafka behaves in
production: well enough to explain it on the fly, failure case included.

## Who does what

- **Claude** writes each scenario's given parts: the symptom, the tests, the README steps, the
  stubs, and the shared harness (containers, topic and consumer-group helpers, data generators).
- **Manu** writes the code that makes the tests pass, and the Debrief at the end.
- Claude explains, reviews, and points to where to look. Claude writes Manu's parts only when
  asked.
- Manu makes every commit and push. Leave changes uncommitted.

## Git

- An exception to the workspace's branch-and-pull-request rule: this is an exercise repository,
  worked on locally with Claude's guidance.
- One branch, `main`. The repository is a codebase Manu wrote and can point to, not a repeatable
  exercise. Claude amends the scenario's exercise commit only when Manu asks.
- Per scenario: one commit adds it (README, tests, stubs), then Manu solves it and commits
  "Solve NN short-name", with the README's Debrief filled in.
- Keep that pair of commits clean, and keep refactoring of solved scenarios small: a solutions
  branch may be built from this history later, with each statement commit as the unsolved state.

## Scenario format

- One Maven module per scenario, named after its lesson, `NN-lesson-name` (such as
  `02-offset-commits`); the README's title is the same lesson name. The package follows the
  business domain, `deepdive.<domain>` (such as `deepdive.wallet`).
- The plan is `ROADMAP.md`: planned scenarios by lesson name, in build order, as bullets, never a
  numbered list. A scenario gets its number when it's built and moves from the roadmap to the
  README's list. Cross-references use lesson names, never numbers.
- The README opens with the symptom, as a business would report it, under the lesson title.
- Each step opens with its goal: the behaviour the code must end up with (refuse, wait, retry,
  commit), stated in its first lines, not in a details list. Test names describe the situation
  and must not suggest a different behaviour than the goal.
- Each step gives the mental model before the APIs: the quantities involved and where Kafka keeps
  them (a small sketch helps), then which calls read or change them. Difficulty may vary between
  steps; the picture is what keeps a hard step solvable.
- Steps: for each, the lesson in one sentence and where to look (a client setting, a listener
  callback, a committed offset, a broker log). No predictions to make before running. The bad
  behaviour shows up as a failing test whose message says what went wrong in business terms (a
  win credited twice, a bet never settled) and hints where to look for the fix, without naming
  it.
- The Steps section opens with the thread through them: one line per step saying what it adds to
  the one before.
- No step that only passes: a step whose tests go green with nothing to fix or decide gets
  skipped. Proof of a fix goes into the step that makes the fix, as one more assertion.
- Every step gives Manu code to fix with a goal: the given code is wrong the way real code is
  (auto-commit left on, a commit before the database write, a handler that trusts it sees each
  record once), and the step's test fails on it showing the damage. Never a test whose *Then*
  Manu writes as an expectation before running.
- Every step's result gets used: it ends in a decision or a comparison that the next step or the
  test depends on.
- One test class per step, `StepN<Behaviour>Test`. Tests follow Given/When/Then comments, JUnit
  assertions, method names that describe the behaviour, no `@DisplayName`.
- READMEs are written for any reader: nothing addressed to Manu personally. Every term and
  abbreviation is explained where it first appears. The README stands on its own: it explains
  every tool, client setting and test pattern it uses.
- The README lists its sources (Kafka documentation, KIPs, client Javadoc) before the
  investigation path.
- An "In a real service" section, before Running, lists what the scenario's service code does
  differently from production on purpose, and what production does instead.
- The README ends with an investigation path: which tools a symptom like this calls for, and
  which other scenarios it connects to. Last comes a Debrief for Manu to fill in after solving,
  always in this shape: `### Questions` (numbered questions specific to the scenario, each
  standing on its own, that someone who solved it can answer), `### Lesson` ("What did this
  exercise teach you?") and `### Feedback` (dated entries: how the exercise felt, such as fair,
  difficult or inconsistent). The Steps thread ends by pointing to it. Feedback gets acted on:
  fix the files it names, and carry the lessons into the next scenario.
- Each scenario has a `READER.md` beside its README: the core of the problem from several angles
  (why Kafka is designed this way, what the alternatives cost, how other systems such as
  RabbitMQ or a database solve the same thing), real incidents and stories with their sources,
  and key points. The README links to it where the background helps.
- A scenario is solvable alone from its README, reader and stubs, with Claude only on call.
  Steps stay few and focused on one lesson each.
- Each stub's Javadoc carries `@see` links to the same APIs the README's "Look at" names, and
  nothing more. The stub and the README together are enough to solve the step without asking.

## Clients and code

- Scenarios use plain `kafka-clients` (`KafkaProducer`, `KafkaConsumer`, `Admin`) first: Spring
  hides the behaviour being learned (commits, rebalance listeners, retries). These modules are
  plain Java, with the code laid out like a real service. Spring Kafka comes in later scenarios,
  where comparing it with the plain clients is the lesson; those modules are Spring Boot apps.
- In each module, the root package `deepdive.<domain>` holds the entry point; `messaging` holds
  producers, consumers and rebalance listeners; `service` holds the business logic, named
  `<Thing>Service`; `repository` holds database access, named `<Entity>Repository`; `model`
  holds records and events, named as plain nouns. Diagnostic helpers live in `tooling`. Test
  classes stay in the root package.
- `src/main` is the service and follows `docs/kafka-client-code.md` wherever the step's mistake
  isn't involved: shared clients, asynchronous sends unless confirmation is needed, the
  settings that matter stated explicitly, clients passed in as `Producer`/`Consumer`/`Admin`.
  Infrastructure that teaches nothing about Kafka (a configuration framework, dependency
  injection outside Spring modules, metrics backends) stays out. Every shortcut a scenario still
  takes is named in its README's "In a real service" section.
- `src/test` is scaffolding, and the README's "How the tests work" says so and links
  `docs/test-techniques.md`, which explains every technique the tests use: its helpers and
  tricks are test techniques, never patterns for the service.
- Production code carries no test hooks (no `Runnable` parameters to interleave). Tests reach in
  the way real test suites do: a Mockito spy on a handler or repository that acts at the right
  moment, a consumer that stops without closing to stand for a crash, a second consumer joining
  the group to force a rebalance.
- Output goes through SLF4J (`log.info`), never `System.out`.
- Every step's test logs what it measured, passing or not: records produced and consumed,
  committed offsets, lag, rebalances seen by the listener, duplicates found. Prefer these counts
  over wall-clock time in assertions; timing tests use wide margins and short client timeouts
  (session, poll interval) set explicitly in the test.
- Every claim in a README and every test is verified by running it against a reference solution
  before Manu sees it. Tests are also run against a plausible wrong solution (the half-right answer
  someone would write first) and must fail on it. Reference solutions live in `.reference/`
  (git-ignored).
- The reference solution is written by a separate subagent on a cheaper model that sees only the
  README and the stubs, never the tests' internals or Claude's notes. If it can't solve a step
  from them, the README or stub is incomplete and gets fixed before Manu sees it.
- Claims about Kafka's behaviour (defaults, timings, guarantees) name their source: the Kafka
  documentation, a KIP, or the client's Javadoc, linked in the README's Sources. A claim from
  memory gets a test or a source before it goes in.
- When Manu gets stuck because a README, stub or test was unclear, fix that file, not only the
  answer in chat.

## Shared harness

- `kafka`: the Kafka container (Testcontainers, fixed image tag, KRaft mode, one broker), and
  helpers to create topics, read committed offsets and lag, and describe consumer groups.
  Scenario modules depend on it in test scope. A three-broker cluster only where replication is
  the lesson.
- `database`: a PostgreSQL container (fixed image tag) and Flyway migrations, added with the first
  scenario that writes to a database (idempotent handlers, the outbox).

## Learning

- The frame is running Kafka in real systems: how it's used, what breaks, how teams find and fix
  it. No "in the interview" sections or model interview answers; key points and what you'd tell
  a teammate instead.
- Kafka 4 and later (KRaft only). Older behaviour comes up only where it explains something still
  true today, or still common in production (the classic rebalance protocol), in a sentence.
- `QUESTIONS.md` is the target question set: the repository is done when Manu can answer each out
  loud without notes, failure case included.
- Drill questions stand on their own, without the exercise fresh in mind: say what each thing is,
  give the setup in full, and mix in questions from older scenarios. They are collected in
  `TASKS.md` for Manu to turn into a Heaped & Stacked muscle by hand in the app. Claude never
  enters them in the app or its database.
- Check Manu's understanding every now and then, especially when an idea isn't landing yet: ask
  Manu to explain it back in their own words, then correct what's missing.

## Sessions

- Start with a short briefing from `TASKS.md`: where things stand and what's next.
- End by adding a line to the session log in `TASKS.md`.
- While Manu works on one scenario, the next one can be prepared in a separate session.
