# Newcomer review of the workshop deck

Reviewed 2026-11-30 from the perspective of a developer comfortable with Kafka and
basic SQL, but new to Flink. The review covered all 37 original slides in the browser.
The revised deck has 48 slides, including the optional AI extension.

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
