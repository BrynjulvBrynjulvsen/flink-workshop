# Newcomer review of the workshop deck

Reviewed 2026-11-30 from the perspective of a developer comfortable with Kafka and
basic SQL, but new to Flink. The review covered all 37 original slides in the browser.
That revision produced 48 slides, including the optional AI extension. The follow-up
below expands the opening for developers with less experience to 52 slides.

## Where the original explanation needed a bridge

| Learner question | What was unclear | Revision |
| --- | --- | --- |
| What runs when I submit SQL? | The definition of Flink was abstract; the component table gave names without showing the event path. | `what-is-flink` shows input, computation, output and state. `roles` separates submission from processing. |
| Is a slot another Kafka partition? | Setup required four slots before explaining slots, operators or jobs. | `execution` shows a filter job's operators sharing one slot and defines parallelism. The drawing is an illustrative allocation, not a live cluster report. |
| How is state different from Kafka retention? | The state table named several types of memory without showing a state change. | `why-state` traces Oslo 120 plus an order for 50, while Bergen's total stays unchanged. |
| Is this a database table or an already-running consumer? | CREATE TABLE jumped into connector and watermark syntax. | `source` maps one JSON message into columns; `sql-lifecycle` separates table definitions from a continuous INSERT job. |
| Which demo button makes something happen? | Run, Send and Observe appeared together, but their independent lifetimes were mostly in the runbook. | `demo-controls` explains each action and distinguishes staged input from the continuous source. |
| Which clock decides where an event belongs? | Two text definitions did not make out-of-order arrival tangible. | `time` places the same two orders in business-time and arrival order. |
| What does `[start, end)` mean? | The window prediction assumed interval notation and tumbling-window knowledge. | `window-buckets` draws adjacent buckets, includes the start and excludes the end. |
| Why is there no output? Will waiting fix it? | Watermark arithmetic was present, but the relationship to finalization was implicit. | `watermark` puts progress and the window boundary on one timeline. `window-progress`, after the demo, explains the marker and why it adds no revenue. |
| Does Kafka update a message in place? | “Updating table” and “upsert” needed a concrete distinction between log history and current state. | `updates` shows replacement totals and the current row. `totals-sql` links GROUP BY to the sink's primary key. |
| What actually comes back after a crash? | The checkpoint slide listed state and positions but did not demonstrate why both matter. | `checkpoint` follows a completed snapshot, a failure and a replay using explicitly illustrative offsets. |
| Where is the model called, and which file controls it? | Both AI architecture slides combined a pipeline, code, configuration, prompts, tables and failure semantics. | Separate slides show the three SQL stages, the Modelfile's two setup paths, the SQL API connection, and the optional Java alternative. |
| Does async mean the model can keep up with any input rate? | Two concurrent calls were mentioned without a queue or capacity explanation. | `ai-backpressure` shows waiting input and bounded in-flight requests. |
| Is red text a broken pipeline or a model disagreement? | The inspector contained the evidence, but newcomers had to infer which column was authoritative for delivery. | `ai-policy` separates usefulness from language; `ai-read-results` uses the observed sarcasm case to compare a model proposal with SQL delivery. |

## Density and visual choices

Most original core slides were not physically overcrowded. Their issue was that
definitions and tables left relationships for the presenter to draw verbally.
Those slides now use diagrams without reducing the existing presentation scale.
Dataset and expected-result tables remain tables, where row comparison is useful.

The AI architecture slides were the densest. The revised sequence gives each question
its own slide, uses larger labels, and leaves implementation details and failure
qualifications in speaker notes and the existing inspector. The Java comparison is
explicitly optional. The live control surfaces retain their existing behavior and
scrollable detail views; explanatory material moves to the slides around them.

Diagrams are editable inline SVG with text alternatives, using the deck's existing
palette and typeface. Color reinforces labels; it is not the only way to identify
state, input, output or an error. Static examples do not pretend to be live metrics.

## Pacing

Keep the three-hour agenda and pair exercises. The added core slides are short visual
explanations within the existing blocks, not extra lecture blocks. Let participants
trace one event, then move to the corresponding demo. Keep the AI section outside
the core three hours. The presenter runbook identifies the walkthrough and optional
Java detail.

## Junior-developer opening, 2026-12-02

The earlier review made individual concepts more visual, but the opening still
assumed that learners understood what sort of system Flink is. It reached slots
and parallelism before establishing the relationship between a familiar consumer,
a submitted job and a continuously running query.

- Added `revenue-question`: the Oslo orders o-1, o-3 and o-4 lead to logical current
  totals of 120, 170 and 200. This introduces the business question before machinery.
- Added `consumer-loop`: familiar Kafka input/output surrounds a consumer with
  remembered totals. Its restart question motivates the runtime responsibilities.
- Clarified `what-is-flink`: a processing engine running alongside Kafka, with the
  developer defining the computation and Flink scheduling work and managing state
  and recovery. Speaker notes retain operational responsibilities and tradeoffs.
- Added `continuous-sql` and moved `sql-lifecycle` into the opening. One query stays
  active as its logical result changes. Table definitions, SELECT and INSERT have
  distinct roles. The later `source` slide provides the concrete JSON/schema mapping.
- Simplified `execution` to source, filter and sink. Moved its previous resource
  allocation diagram to `slots`, immediately after the actual cluster snapshot.
- Reworded the early window outcome in everyday language. Kept all existing demo
  anchors and actions, and used editable SVGs with accessible titles/descriptions.

Pacing is now 25 minutes for the introduction and 10 for the cluster tour. Exercises
still start at minute 35, and the optional AI material remains outside the three hours.
The new revenue diagrams illustrate the running-total query, not window finalization
or a guaranteed sequence of physical Kafka messages.

## State durability and Kafka Streams comparison, 2026-12-02

The deck now has 56 slides. Added four focused explanations without changing the
runtime or exercise behavior:

- `state-storage`, after `why-state`, separates actively used managed state from
  checkpoint storage. It introduces the recovery copy before discussing backends.
- `streams-state`, in the recovery section, maps typical Kafka Streams state stores
  and replicated changelogs to Flink managed state and coordinated checkpoints.
  Logging/checkpointing qualifications and standby/restore details live in the notes.
- `checkpoint-barriers` shows one checkpoint ID following the internal dataflow and
  completion after the required acknowledgments. It precedes the existing concrete
  restore-and-replay example. Notes distinguish aligned and unaligned checkpoints.
- `recovery-scope`, before the live restart, compares our surviving Docker volume
  and running JobManager with durable production storage, coordinator failover,
  retained input and replacement capacity. Existing external-effects limits remain.

The state diagram is a one-minute introduction; the recovery additions take about
four minutes within the existing recovery block. No new operational guarantee is
implied by either the diagrams or the workshop's worker-restart evidence.

## Vertical supporting detail, 2026-12-02

Grouped 15 supporting slides into eight vertical stacks, retaining all 56 named
content slides and reducing the horizontal route to 41 stops. Added linked Explore
and Back to topic cues. The main route retains predictions, live demos, exercises,
event-time/watermark prerequisites and the local recovery scope. Reveal uses default
navigation and horizontal.vertical numbering. Workshop-specific changes remain outside
vendored assets. Layout checks now enumerate leaf slides, including nested ones.
