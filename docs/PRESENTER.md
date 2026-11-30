# Presenter runbook

Use README's 180-minute agenda. Pair developers and ask for predictions before each
command. Prepare images before the meeting with `scripts/up.sh`; run the smoke check
and then reset once so attendees see a clean first run. Keep three windows visible:
Reveal slides at :18088, Flink dashboard at :18082, and a terminal in this repository.
The slides are the primary deck, including runnable solution checkpoints and live observations.
Press arrows to navigate, Esc for overview and F for fullscreen. Speaker notes live
in `aside.notes` in the HTML. This small vendored Reveal build has no speaker-notes
plugin, so use this runbook for presenting rather than relying on the S key.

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
opening the SQL inspector, or on an error. The inspector stays still while you read it. Use **Refresh** for a single sample. A blue output pulse means the sampled
Kafka output count increased; it is not a measured throughput animation. Initial
snapshots and reconnects establish a baseline without replaying pulses. Error messages
retain and label previous results stale. Navigation never submits SQL or produces data.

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

Open `#/ai-intro`, predict the two independent flags, then use `#/ai-architecture`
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
compare outcomes; record counts can include repeats after replay/recovery. Two slots
are used (one inference, one SQL). The source persists across navigation and closing
the deck. End by pausing comments and stopping both jobs. See AI-STRETCH.md for
terminal controls, model changes, connectivity and the limits of the measurements.

### AI architecture walkthrough

Between the example and live demo, `#/ai-architecture` follows one comment across
the two Flink jobs. Point to `FeedbackJob.Inference.asyncInvoke()` as the location
of the Ollama HTTP call. The Modelfile creates the named model and its instructions;
the request supplies the comment and response schema. `04-feedback-tables.sql`
maps Kafka topics to SQL tables, while the solution's `INSERT` starts the routing
job. Ask which file would change model interpretation versus routing. On the next
slide, open **Inspect pipeline** to connect the diagram to the actual source files.
