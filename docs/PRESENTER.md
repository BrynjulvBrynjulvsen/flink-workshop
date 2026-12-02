# Presenter runbook

Use README's 180-minute agenda. Pair developers and ask for predictions before each
command. Prepare images before the meeting with `scripts/up.sh`; run the smoke check
and then reset once so attendees see a clean first run. Keep three windows visible:
Reveal slides at :18088, Flink dashboard at :18082, and a terminal in this repository.
The slides are the primary deck, including runnable solution checkpoints and live observations.
Press arrows to navigate, Esc for overview and F for fullscreen. Speaker notes live
in `aside.notes` in the HTML. This small vendored Reveal build has no speaker-notes
plugin, so use this runbook for presenting rather than relying on the S key.

## Visual walkthrough for Flink newcomers

The 56-slide deck includes short visual explanations and the optional AI extension.
Keep the same three-hour agenda and protect exercise time. Use each diagram to trace
one record rather than reading every label aloud. The review notes and rationale are
in [SLIDE-REVIEW.md](SLIDE-REVIEW.md).

- Opening, 0–25 minutes: start with `revenue-question` and the Oslo orders worth
  120, 50 and 30. Ask how a consumer would keep the total current. `consumer-loop`
  connects that familiar code to remembered totals, then asks what survives a restart.
  `what-is-flink` replaces the consumer with a submitted job and introduces Flink's
  responsibility for executing work, state and recovery. The team still chooses
  processing rules and settings and owns operations. Avoid implying that every
  consumer needs Flink.
- `why-state` introduces separate values per region. Spend about a minute on
  `state-storage`: the worker uses managed state while processing, and a completed
  checkpoint saves a recovery copy with source positions. SQL aggregations create
  that state automatically. Explain backend versus checkpoint storage as two roles,
  saving backend choices and snapshot mechanics for questions. `continuous-sql` reuses the
  Oslo sequence to show one query updating its logical result to 120, 170 and 200.
  These are illustrative result states, not a live display or an exact Kafka message
  count. `sql-lifecycle` explains definitions versus submission before the cluster
  tour. SELECT can display results; INSERT publishes to the configured sink.
- `execution` traces a paid and a cancelled order through source, filter and sink.
  Explain only the processing steps here. Use cases and tradeoffs finish the opening.
- Cluster tour, 25–35 minutes: `roles` locates submission and processing. Run the
  setup check and take a `cluster-demo` snapshot, then use `slots` to interpret
  worker capacity. Parallelism 1 gives one instance of each operator; default slot
  sharing lets the filter job use one slot. Four configured slots do not automatically
  create four copies. Slots are neither Kafka partitions nor dedicated CPU cores.
  The diagram is illustrative; the snapshot shows actual occupancy.
- Before the first query: `demo-controls` separates publishing, processing and
  observing. `source` maps Kafka JSON to SQL columns and reconnects to the earlier
  CREATE TABLE explanation. Keep staged and continuous input modes separate.
- Before windows: trace o-3 and o-4 on `time`, then place them in `window-buckets`.
  On `watermark`, point to :03 progress and :10 window end. Ask for predictions.
  After the live demo, `window-progress` explains the :20 marker and :15 watermark.
- Before totals: `updates` distinguishes update history from the current row.
  `totals-sql` connects the grouping key to the output key. The message sequence is
  illustrative; actual sink buffering or replay can change physical output counts.
- Before recovery: `streams-state` compares the familiar Kafka Streams state store
  and changelog with Flink managed state and coordinated checkpoints. Read it as
  typical mechanisms, not identical implementations. For a group new to Kafka Streams,
  use this as a brief reference rather than introducing a second framework in depth.
  `checkpoint-barriers` follows checkpoint #7 through source, aggregation and sink.
  A barrier travels inside Flink, not as an application record in the Kafka topic.
  Completion requires all necessary acknowledgments. Keep multi-input alignment and
  unaligned checkpoints in questions rather than the main walkthrough.
- `checkpoint` then shows a saved total and next source offset together. Ask what
  would go wrong if only one were restored. Its offsets are illustrative, while the
  live checkpoint inspects actual recovery evidence. On `recovery-scope`, explicitly
  distinguish our surviving shared Docker volume and running coordinator from
  production durable storage, JobManager HA metadata/failover, retained input and
  replacement workers. A configured five-second interval does not guarantee a
  completed checkpoint every five seconds. A sink acknowledgment does not establish
  exactly-once HTTP calls, model invocations or other external effects.

The opening gets five more minutes and the cluster tour takes ten, preserving the
first exercise's start at minute 35 and the full three-hour agenda. The AI
extension remains optional; the Java comparison can be skipped for a SQL-first group.
Budget roughly four minutes of the 150–170 recovery block for the comparison,
checkpoint mechanism and demo scope. Preserve the restart exercise and use the
existing recovery diagram as a quick prediction instead of repeating its explanation.

## A continuous stream for live demos

Use continuous production when explaining what a streaming query does over time.
Start on `filter-demo`, click Run solution, open **Source stream**, then Start stream
at 5 events/s. Input and paid output should keep changing. The source controls stay
available across the deck. Acknowledged sends are Kafka production evidence, not
Flink processing evidence; use output and job state for the latter.

Stop the filter job, navigate to `window-demo`, run its solution and choose Observe
live. Replayed input catches up, then new ten-second windows close as timestamps
advance. The output table includes each window's end time. Switch to the totals
solution to show changing current values for all three regions. Apply rate at 1 or
20 events/s to change the pace without creating a second generator.

For a continuous recovery demonstration, leave the producer and totals job running,
wait for a completed checkpoint, then restart the TaskManager from the terminal.
Observe checkpoint restoration and continued totals. Do not send the fixed recovery
fixture or expect Oslo 1224 in this mode. To compare state precisely, pause the source,
wait for processing/checkpoint completion, record totals, restart the worker and then
resume production. Compare job/checkpoint metadata as well as output.

Pause stream before returning to deterministic exercises. The source runs in the
controller, independently of the browser and SQL jobs. Closing the inspector or
pausing observation affects only the display. A controller restart leaves the source
paused; its status counter refers to the current producer run. An unavailable status
may mean the producer is still running; retry Pause or use `scripts/seed.sh pause`.

A paused stream does not advance watermarks or undo existing data. Continuous records
invalidate the fixture-only predictions and can make January fixture events late.
Use an explicit workshop reset before the staged flow below. The browser blocks
fixture sends after generated events are detected; terminal fixture scripts remain
manual tools and should follow the same rule.

## On-slide demo flow

The checkpoint slides show Kafka input, Flink job state and actual Kafka output side by
side, following the live-system presentation pattern in kafka-migration-demo.
Start from clean workshop topics. Use **Inspect SQL** at any checkpoint for the exact
solution and shared DDL, detailed job/checkpoint metadata, and Kafka keys/values/offsets.
The visible tables are bounded to five rows (generated IDs are shortened); the inspector retains up to 100 history rows.

| Checkpoint | Presenter actions | Observe |
| --- | --- | --- |
| `filter-demo` | Run solution, Observe live, Send initial | Four paid orders; cancelled order stays in input |
| End of filter | Stop solution | Job becomes CANCELED; output persists |
| `window-demo` | Run solution, Observe live; wait, then Send advance | Empty result before advance, then Oslo 3/200 and Bergen 1/80 |
| `late-predict` | Observe live, Send late | Late order appears in input; completed window does not change |
| End of late demo | Stop solution | Cancel the window job before totals |
| `totals-exercise` | Run solution, Observe live | Latest keyed rows: Oslo 4/1199 and Bergen 1/80 |
| `recovery-demo` | Observe live; wait for a completed checkpoint; restart worker from terminal | Same Job ID returns RUNNING with a restored checkpoint |
| Recovery completes | Send recovery | Latest Oslo 5/1224; then Stop solution |

The restart command is `docker compose restart taskmanager`. It deliberately stays
in the terminal; the demo API has no Docker socket or arbitrary-command endpoint.
**Run solution** on the recovery or late slide is available for troubleshooting but
a normal staged demo reuses the existing job. Rerunning reads retained input and can
change watermark timing. The API refuses duplicate active solutions, repeated fixture
IDs, late input before two window outputs, and recovery input before checkpoint restoration.

Observation polls only after **Observe live** and stops when leaving a checkpoint,
opening the SQL inspector, or on an error. The inspector stays still while you read
it. Use **Refresh** for a single sample. Background polls keep controls and unchanged
rows stable; counts update without a flash animation. Explicit actions still show
loading feedback. Error messages retain and label previous results stale. Navigation
never submits SQL or produces data.

Deck jobs use names `workshop-demo-filter`, `workshop-demo-windows` and
`workshop-demo-totals`; only the pipeline name differs from terminal solution execution.
Stop controls cancel only matching deck jobs. Terminal and deck jobs share topics, so
avoid concurrent solutions and repeated fixture sends from another terminal. One
controller serializes mutations across tabs; this is a local teaching tool, not a
multiuser job service. Both snapshot tables represent separate reads, not an atomic
Kafka/Flink transaction. The observer reads incrementally, retains a 100-record display history and keeps
latest upsert values for all observed keys. A controller restart rebuilds that state
from retained Kafka input; a large backlog may require another refresh.

The terminal equivalents below remain useful for the participant exercises.

## Before people arrive

- Check one TaskManager / four slots, no active jobs and empty input after reset.
- Open `data/initial.jsonl`, `sql/00-tables.sql` and each solution in the editor.
- Keep the output consumer visible. Ctrl+C stops the observer only.
- Explain the intentionally single-partition input: all event timestamps advance
  one source watermark. With multiple partitions, the minimum active watermark can
  stall progress; idle-source timeouts are a separate policy, not a default fix.
- Use English material as written; examples use Oslo and Bergen and UTC timestamps.

## Demo 1 · paid orders

Open `/#/filter-predict`. Ask for the number of outputs and the rejected row.

```sh
./scripts/sql.sh sql/solutions/01-filter.sql
./scripts/read.sh paid-orders
# Another terminal:
./scripts/send.sh initial
```

Show the RUNNING task in Flink. On `/#/cluster-demo`, click Refresh cluster to show
actual job state in the deck. Four paid rows should appear in the terminal. Kafka
production completion and Flink output are different observations. Then show the
SQL and ask pairs to implement exercise 1. Avoid sending the fixture twice in a
shared demonstration. Participants each have their own stack.

## Demo 2 · a window that waits

Cancel demo 1 with its Job ID. Submit the window query. Reuse retained initial input.

```sh
./scripts/sql.sh sql/solutions/02-windows.sql
./scripts/read.sh revenue-windows
```

Ask why waiting does not produce a result. Latest event time is 12:00:08 and the
watermark is about 12:00:03. Send `./scripts/send.sh advance`, then wait for output:
Oslo 3 / 200 and Bergen 1 / 80 in [12:00:00, 12:00:10). Explain the deliberate marker.
Keep this job running through the break and late-arrival discussion.

## Demo 3 · late data and updates

Wait until both window results exist before `./scripts/send.sh late`. The window
does not change. Show the late input in Kafka. Cancel the window job and submit:

```sh
./scripts/sql.sh sql/solutions/03-totals.sql
./scripts/read.sh region-totals
```

Read the latest row per Kafka key: Oslo 4 / 1199, Bergen 1 / 80. This total has no
window boundary, so it includes the late order. Explain why summing successive
upsert values would double count. Query shape determines whether the result appends
rows or updates them; connector choice must match.

## Demo 4 · worker recovery

Keep the totals job running. Find a completed checkpoint in its dashboard. Record
the Job ID and current totals. Run `docker compose restart taskmanager`. Wait for
the same job to return to RUNNING and show a restored checkpoint. Then send
`./scripts/send.sh recovery`. Latest Oslo becomes 5 / 1224. Show the source and state
recovery evidence, and explicitly limit the claim to this worker failure.

Do not equate checkpointing with exactly-once emails, HTTP calls, or append Kafka
outputs. This setup does not demonstrate JobManager HA or machine-loss recovery.

## Recovery when the demo goes wrong

A failed query: inspect Flink's Exceptions tab and TaskManager logs, correct SQL,
cancel the failed/replaced job as needed, then submit again. A new job starts from
earliest input and does not clear output. To regain deterministic counts, announce a
reset and run `scripts/reset.sh --delete-workshop-data`, then stage input again.
Use completed solution files if pairs run out of time. Do not invent live results:
if Docker is unavailable, present the expected-result tables as predictions and
reschedule hands-on execution. The deck reports unavailable snapshots explicitly.

## Facilitation choices

If setup takes longer, skip the optional 20-second-window variation. Preserve the
late-order discussion and checkpoint demo. Keep joins, CEP, CDC, custom Java operators,
savepoint upgrades and production deployment as follow-up topics, not hidden
prerequisites for this session. Spend the final ten minutes mapping one team problem
to timestamp, key, state retention, output semantics and operational ownership.

## Optional AI stretch

Open `#/ai-intro`, predict the two independent flags, then use `#/ai-sql-architecture`
to explain the implementation before moving to `#/ai-demo`.
Check model, warm up if needed, run inference and SQL, then start the 12-case sample
at one comment every five seconds. The same source can loop over all 60 comments.
The table shows the last four attempts; scroll or inspect up to 100 outcomes.

Keep mistakes visible: the sample includes sarcasm, profanity with useful billing
feedback, pure insults, and a support-delay complaint the model has sometimes dropped.
Expected labels are authored judgments, not model inputs. Do not promise the same
mistakes on each run. The SQL result and raw rewrite can differ because appropriate
text is preserved deterministically. The inspector includes exact Java, SQL,
Modelfile, schema, raw responses, attempt identity and checkpoint metadata.

Source and inference rates can differ. Pause input and let the jobs drain, then
compare outcomes; record counts can include repeats after replay/recovery. SQL mode
uses three slots (predict, validate, route); Java mode uses two. The source persists across navigation and closing
the deck. End by pausing comments and stopping inference and routing. See AI-STRETCH.md for
terminal controls, model changes, connectivity and the limits of the measurements.

### SQL architecture walkthrough

`#/ai-policy` separates useful content from inappropriate language. Then
`#/ai-sql-architecture` traces the three jobs and their Kafka boundaries.
`#/ai-model-wiring` follows the Modelfile into model creation and the explicit SQL
prompt. `#/ai-sql-call` isolates CREATE MODEL configuration and ML_PREDICT.
Inspect the rendered model SQL and its explicit Ollama endpoint.
The prompt is copied from the Modelfile, because the provider supplies its own system
message. The provider uses JSON object mode; SQL validates fields without correcting
wrong labels. HTTP failures produce a FAILED job, visible in the inspector; they do
not produce an individual error row. Fix the service before explicitly resubmitting.
Changing validation alone can replay predictions without another model call.

### Java architecture comparison

The optional `#/ai-architecture` follows one comment across the two Flink jobs.
Point to `FeedbackJob.Inference.asyncInvoke()` as the location
of the Ollama HTTP call. The Modelfile creates the named model and its instructions;
the request supplies the comment and response schema. `04-feedback-tables.sql`
maps Kafka topics to SQL tables, while the solution's `INSERT` starts the routing
job. Ask which file would change model interpretation versus routing.

`#/ai-backpressure` shows the two-call concurrency limit and waiting input. Explain
that the queue is illustrative, not a live lag metric. `#/ai-read-results` uses the
observed sarcasm example: correct flags, an unnecessary rewrite, and SQL preserving
the original. This is a model-policy disagreement rather than a validation failure.
On `#/ai-demo`, open **Inspect pipeline** to connect these diagrams to actual files
and inspect the current model output. Do not promise the same mistakes on every run.

## Horizontal route and supporting detail

The deck retains 56 content slides, now arranged as 41 horizontal stops. Left/Right
follows the main workshop. Down/Up explores supporting explanations. Space traverses
all content, including vertical slides, so use arrow keys for the shorter route.
Underlined “Explore” cues link to individual details; “Back to topic” returns to the
anchor. Named URLs remain unchanged. Section numbering now uses horizontal.vertical.

Vertical groups: Flink overview (consumer and operators), state (storage), continuous
SQL (submission lifecycle), cluster snapshot (roles and slots), window demo (progress
and expected results), upserts (grouping/output keys), recovery (barriers and Kafka
Streams), and AI architecture (model wiring, API, Java alternative and backpressure).
Predictions, exercises and live demos remain on the horizontal route. Event time,
watermarks, and the local-versus-production recovery limits remain core material.

For newcomers, visit the short explanatory branches. For experienced participants,
use them for questions. Leaving a demo in either direction pauses observation;
returning requires an explicit observation action. Navigation never starts jobs or
produces events. The source producer and running jobs retain their independent lives.
