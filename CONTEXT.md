# Current implementation

Updated 2026-11-30.

This standalone three-hour SQL-first workshop owns Kafka, Flink 1.20.3 JobManager
and TaskManager, the 3.4.0-1.20 Kafka SQL connector, SQL Client, SQL Gateway, a small
Python demo controller and Nginx/Reveal slides. No sibling runtime, host Java,
Gradle or cloud account is required. All SQL submission paths explicitly select
remote execution; the gateway plans and submits, and TaskManagers execute jobs.

The 36-slide deck retains the vendored Kafka presentation framework. Five checkpoint
slides now follow kafka-migration-demo's live-system presentation pattern: Kafka
input, Flink job state and actual Kafka output stay visible alongside explicit
controls. Local implementation lives in slides/js/demos.js and workshop.css;
no shared vendored assets or sibling checkouts were changed.

Run solution reads the same SQL solution files used in exercises, through a fresh
SQL Gateway session with the shared table setup. The only runtime override to a
solution is its pipeline name (workshop-demo-filter/windows/totals), so Stop solution
cancels only deck jobs. Detached INSERT jobs survive closing the planning session.
The API exposes fixed solution/fixture/source-stream actions, not arbitrary SQL, shell commands,
Docker access or reset. Mutations are serialized, reject cross-origin browser forms,
and refuse duplicate active solutions or fixture IDs already present in input.

Observe live polls every two seconds after a completed request, only after an
explicit click. Navigation, opening the SQL inspector and errors stop observation;
returning to a slide does not resume it. Refresh takes a single snapshot. A blue
output pulse only signals an increase between observed samples. SQL inspection
includes table DDL, job/checkpoint metadata and up to 100 Kafka records with keys
and offsets. The observer consumes incrementally, retains only 100 history rows per topic, and
materializes latest upsert values by key even when a key is absent from that recent
history. It rebuilds from retained Kafka records on controller restart and tracks
fixture IDs independently of display history. Snapshots read separate sources and
are not atomic. The old 1000-record limit has been removed. Previous results remain visibly stale on errors.

Guided exercises and demos cover filtering, event-time windows, late input, keyed
upsert totals and checkpoint recovery. The worker restart remains a terminal command;
the deck inspects restored checkpoints and publishes the follow-up event. This
local session cluster has no JobManager HA or machine-loss durability. Append sinks
are at-least-once; recovered state does not prove exactly-once external effects.

## Continuous source

The global Source stream control starts, pauses and changes a single producer's
rate (1, 5 or 20 events/s). scripts/seed.sh controls the same producer from a terminal.
It creates unique IDs, current UTC event timestamps, three regions, varying amounts,
one cancelled order in every five, and two seconds of disorder for every seventh
order. These timestamps advance watermarks naturally for the existing SQL windows.
The rate is a target bounded by Kafka acknowledgment latency, with no catch-up bursts.

The controller starts paused. Explicit start creates one daemon producer thread;
repeated start changes its rate. Pause waits for an in-flight send and joins the
thread. Failures stop production and surface an error. Production continues across
slide navigation, page closure, observer pause and SQL job cancellation. A separate
read-only status poll keeps the global deck indicator current. Starting the producer
on a checkpoint explicitly starts that slide's observation too.

Generated data invalidates fixture-only totals even after pausing. The deck labels
continuous snapshots, disables fixture buttons, and the API refuses staged sends
while the generator runs or generated orders remain in Kafka. Use an explicit reset
before returning to staged exercises. The observer reconstructs this distinction
after restart. Short IDs in the on-slide tables retain the run suffix and sequence;
full IDs remain available in the SQL inspector's record history.

## Verification performed

- Compose validation and Python/JavaScript syntax checks passed.
- The isolated project flink-workshop-check used its own network, volumes and ports
  18083/18089. Main workshop data was not reset for this extension's validation.
- tests/demo_smoke.py passed against real Kafka and Flink through the slide server:
  filter output, empty window before advancement, exact window results, late-event
  exclusion, running totals, duplicate job/fixture rejection, premature late/recovery
  rejection, and same-job checkpoint restoration after TaskManager restart. Oslo
  continued to five orders / 1224, with Bergen one order / 80.
- The first API test attempt hit a test-only null completed-checkpoint assumption.
  The observer was fixed and the full clean-stack rerun passed.
- The opt-in real browser check passed: Chrome clicked Run solution, observed actual
  totals, inspected the SQL and output, and stopped that same job through deck controls.
- Eight fixture browser checks passed across runs, covering explicit actions, safe
  text rendering, busy buttons, polling lifecycle, stale/error handling, bounded
  snapshots, all 32 slides at 1440×960 and 1280×800, and populated checkpoints.
  A clipping assertion caught the fifth input row; spacing was corrected and both
  populated-layout checks passed again. Screenshots of the slides and inspector
  were visually reviewed. Fixture checks are separate from real execution evidence.

The original terminal smoke check was rerun successfully on a fresh isolated stack
after the extension. It verified TaskManager assignments, the same staged results,
and restoration of checkpoint 2 after a worker restart. See the presenter runbook for exact
control order and terminal alternatives. Both smoke scripts require fresh input and
output; neither automatically clears data. Do not reset a participant's stack merely
because the test requires a fresh baseline.

Previous handoff: the main workshop remained running at ports 18088/18082 with empty
input and no deck jobs. Validation used the separate test stack; its containers and
volumes were removed after the successful checks. Reload the slide page to load the
new controls. Start at #/filter-demo and follow the presenter runbook.

## Continuous-source validation

- tests/stream_smoke.py passed on the isolated flink-workshop-check stack: more than
  1050 acknowledged orders, actual continuous filter output, windows closing without
  markers, exact final keyed totals, rate changes, pause/resume, and controller
  restart staying paused while reconstructing the complete latest keyed values.
- Unit checks passed for producer lifecycle, duplicate-start handling, unique IDs
  across runs, broker failure reporting, and bounded observation beyond 1000 records
  while retaining a sparse key and applying tombstones.
- Ten fixture browser checks passed; the staged real-browser test was intentionally
  skipped for this dataset. A separate real-browser stream check passed, clicking
  Start stream/Pause stream against actual Kafka/Flink and observing increasing input.
  Stream-control and continuous-input screenshots were visually inspected.

- The final staged tests/demo_smoke.py rerun also passed on fresh test topics,
  including exact fixture totals and same-job checkpoint restoration to Oslo 1224.
  This verifies the incremental observer still supports deterministic exercises.
- The installed controller and its same-origin slide proxy both report paused,
  zero sends in the new producer run, and no producer error. Main Kafka data and
  Flink jobs were preserved during the controller-only update.

Current handoff: reload the deck, run a solution, then open Source stream and click
Start stream. Source production remains paused until that explicit action. The
temporary validation stack was removed after verification.

## AI stretch planning and local model, 2026-11-30

The user agreed to a Gemma 3 4B stretch exercise: preserve useful feedback expressed
abusively, flag the original inappropriate language, and rewrite the feedback into
one neutral sentence. docs/AI-STRETCH.md records the agreed pipeline, SQL-first
exercise, continuous shuffled source, deck controls, implementation sequence and
the distinction between implemented model preparation and planned Flink integration.

models/customer-feedback/Modelfile packages the policy and fixed few-shot messages
using gemma3:4b, temperature 0, context 4096 and output cap 256. The adjacent response
schema is passed per request. Created flink-feedback:v1 in the user's local Ollama;
the base model was already installed. No workshop containers, topics, jobs or source
producer settings were changed. No inference pipeline or deck controls exist yet.

tests/feedback_model_smoke.py sends twelve synthetic single-sentence cases to local
Ollama, with expectations kept separately. It verifies installed system/examples,
checks types, labels, copying, null feedback and retained sample abuse, and prints
raw outputs and latency for manual review. Compose config, Python syntax, JSON and
fixture ID checks passed. Real Flink/browser smoke tests were not rerun because this
change only adds the planning/model/evaluation files and a README link.

Final local model evaluation completed all twelve responses but exited 1 with two
failures: feedback-07 unnecessarily rewrote appropriate sarcasm; feedback-10 dropped
the useful three-week support-delay complaint despite correctly flagging its insult.
Ten cases passed; final subsequent-request median was 1.15s. Full details and model
digest are in docs/AI-STRETCH.md. Do not report the regression suite as passing or
these host HTTP requests as actual Flink execution. The proposed SQL projection
preserves appropriate original text deterministically, but classification mistakes
still require evaluation. Next runtime milestone is TaskManager-to-Ollama connectivity
and a supplied Java Async I/O job on the actual local cluster, followed by SQL and deck.


## Implemented AI stretch, 2026-11-30

The optional AI pipeline is implemented and installed. It adds 60 original synthetic
single-sentence comments, separate evaluation labels, an independent shuffled source,
three Kafka topics and three slides (#/ai-intro, #/ai-demo, #/ai-exercise). The first
12 cases retain the earlier model-evaluation sample. Expected labels are only joined
by the observer; they never enter Kafka input or the Ollama request.

flink-ai/ builds a Java 17 shaded JAR in the demo-api Docker build. The controller
uploads that fixed artifact to the existing JobManager REST endpoint; there is no
arbitrary artifact, URL, SQL or shell API. The job refuses LocalStreamEnvironment,
uses KafkaSource, AsyncDataStream.unorderedWait (parallelism 1, capacity 2), host
Ollama HTTP and an at-least-once Kafka sink. Explicit Jackson core/databind/annotations
versions avoid Maven dependency mediation mismatches; the package is relocated.
No changes to the Flink runtime image were needed.

Every outcome retains original text, raw response, attempt ID, model digest at
submission, effective prompt/schema hash, latency and either validated fields or
an error. A 60s HTTP deadline and 70s operator deadline bound waits. Transport/HTTP
failures open a task-local circuit; subsequent events produce visible errors until
job restart. There are no automatic HTTP retries. Schema validation deliberately
does not rewrite semantic mistakes. Recovery can repeat model calls.

sql/04-feedback-tables.sql and sql/solutions/04-feedback.sql form a separate SQL job.
The keyed output routes every outcome to feedback/irrelevant/error. Useful abusive
comments keep inappropriate=true and the model rewrite; appropriate feedback uses
the exact source sentence. Errors and irrelevant results have null delivered text.
Raw attempts remain in enriched-comments. An incorrect relevance flag still causes
lost feedback and is highlighted by the deck, rather than hidden or silently fixed.

The AI source supports 12/60 comments, recorded shuffle seed, one pass/continuous
reshuffling and 0.2/1/5 events per second. Start while active changes only the rate;
pause before changing the corpus or seed. It is separate from the order producer.
Source pause remains available while a slow job action is in progress. Navigation
is passive and stops observation, not source production. Inspect pipeline shows
Java, SQL, Modelfile, schema, job/checkpoint metadata and raw outcome history. History
is bounded to 100 per topic; counts include repeat attempts and output replays.
There is no unbounded latest-event map for the AI topics. SQL decision correlations
outside sampled history are explicitly labelled pending or outside history.

Verification completed:
- Compose, shell, JavaScript, Python, XML, JSON and 60-comment corpus checks passed.
- JAR compiled and ran on the dedicated flink-workshop-check stack (18083/18089).
  Early validation caught a reserved SQL column and mismatched Jackson dependencies;
  both were corrected before a clean-stack rerun.
- tests/feedback_smoke.py passed with real local Gemma: twelve outcomes and exact SQL
  projections, actual TaskManager assignments, recorded identity, duplicate-start
  rejection, source pause, checkpoint completion, same-job recovery, unique new events
  and repeatable shuffle order with no evaluation labels in input.
- The real model reproduced the two known sample disagreements: unnecessary rewriting
  of appropriate sarcasm and incorrectly dropping the support-delay complaint. These
  were reported, not treated as integration failures. Model-only quality tests still
  have their documented failures; do not claim perfect classification.
- The full browser fixture run passed 13 checks (three live checks skipped), including
  all 35 slides at 1440x960 and 1280x800. A subsequent real feedback browser run passed,
  starting both jobs, streaming into a second shuffled cycle, pausing input and
  observing new-run outputs. Real slide/inspector screenshots were visually reviewed.
- A final four-check feedback fixture run passed after making Pause comments available
  during slow submissions. It covers safe text, visible mistakes, inspector, stale
  failures, navigation, populated layouts and the independent pause action.
- tests/feedback_errors.py passed against a clearly labelled HTTP test double through
  actual Flink: malformed responses retain raw response text, HTTP 503 opens the circuit, and
  subsequent events route to error without useful feedback. This is separate from
  the real Gemma evidence. The fixture is never part of normal workshop startup.
- The original scripts/smoke.sh passed on fresh order topics in the dedicated stack,
  including all filter/window/late/upsert results and same-job recovery to Oslo 1224.

Installed handoff:
- Main Kafka data and all three existing running order jobs were preserved; their Job
  IDs were verified unchanged after replacing only the controller and reloading Nginx.
- The active order source was paused to finish its in-flight send, then resumed at its
  prior 5/s rate with a fresh run ID. Acknowledged production was verified afterward.
- The three feedback topics are empty, the comment source is paused, and no AI jobs
  have been submitted on the main stack. The installed model check and same-origin
  deck API both work. One slot is currently free; stop an earlier solution to free a
  second slot before running inference plus SQL. Existing jobs were not cancelled.
- The final prompt hash includes the raw schema text so output-field ordering changes
  remain distinguishable. Installed promptHash begins 35b04874; model digest remains
  e87b247d. Source instructions and examples must match the local Modelfile.
- Reload http://localhost:18088/#/ai-demo, Check model, Run inference, Run SQL, then
  Start / apply rate. docs/AI-STRETCH.md has participant and presenter instructions.
- The disposable test stack, HTTP fixture, network and both test volumes were removed
  after verification. No test jobs or generated comments were added to the main stack.


## AI architecture slide, 2026-11-30

Added #/ai-architecture between the AI introduction and live demo. The editable
flow distinguishes the Java inference job, raw Kafka outcomes and SQL routing job.
It names FeedbackJob.Inference.asyncInvoke / HttpClient.sendAsync, the /api/chat
request, Modelfile-created model, schema, Kafka table definitions and SQL INSERT.
Speaker notes trace controller arguments and topic/table names; the presenter
runbook includes the walkthrough. Vendored assets and running services were unchanged.

Compose validation passed. Both all-slide browser layout checks passed for the
36-slide deck at 1440x960 and 1280x800, and the new slide screenshots were visually
reviewed. No runtime smoke rerun was needed for this static presentation change.
Reload http://localhost:18088/#/ai-architecture to view it.
