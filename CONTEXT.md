# Current implementation

Updated 2026-11-30. See the Flink 2.3 migration section at the end for the latest
runtime, SQL inference behavior and verification; earlier entries are historical.

This standalone three-hour SQL-first workshop owns Kafka, Flink 2.3.0 JobManager
and TaskManager, the 5.1.0-2.3 Kafka SQL connector and 2.3.0 OpenAI model provider, SQL Client, SQL Gateway, a small
Python demo controller and Nginx/Reveal slides. No sibling runtime, host Java,
Gradle or cloud account is required. All SQL submission paths explicitly select
remote execution; the gateway plans and submits, and TaskManagers execute jobs.

The 37-slide deck retains the vendored Kafka presentation framework. Five checkpoint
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
returning to a slide does not resume it. Refresh takes a single snapshot. Background
polls update quietly, without disabling controls or pulsing output. SQL inspection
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


## Flink 2.3 migration and SQL inference, 2026-11-30

The upgrade is implemented and installed on the main stack. Pinned Flink 2.3.0,
Kafka connector 5.1.0-2.3 and OpenAI provider 2.3.0 replace the 1.20 baseline. The Java
comparison recompiles with org.apache.flink.util.ParameterTool. Flink 2.3 requires
explicit upsert conflict handling: routing now uses ON CONFLICT DO DEDUPLICATE.
This preserves latest-arrival behavior but uses materialization state.

SQL ML_PREDICT is now the default deck/CLI inference action; run-java selects the
existing native HTTP implementation. Both share source and routing, and duplicate
inference across modes is rejected. SQL inference launches two jobs: model calls
into feedback-predictions, then field validation into enriched-comments. Routing is
a third job and uses the existing participant SQL. The controller renders fixed SQL
with escaped literals; policy/examples come from the Modelfile, because the provider
supplies its own system message. The SQL prompt hash distinguishes its JSON object
request from Java's schema-constrained request. Raw predictions are persisted before
validation, so validation can be rerun without further model calls.

Provider behavior was verified, not assumed from docs. CREATE MODEL in 2.3 rejects
metadata output columns even though the OpenAI provider documents them. IGNORE would
drop failed rows without metadata, so SQL uses FAILOVER. Automatic HTTP retries and
inference restarts are disabled. HTTP/timeout/worker failure leaves a visible FAILED
job; exceptions are included in the inspector. Resubmission replays input. Invalid
model text remains a raw Kafka record and a SQL error outcome. SQL exposes assistant
content rather than full HTTP response, no per-call latency, and field validation
rather than the Java operator's exact schema validation. Semantic errors are never
silently repaired. Java retains its circuit, per-event errors and worker recovery.

The 37-slide deck adds #/ai-sql-architecture, retains the Java comparison diagram,
and exposes SQL/Java selection with inert navigation. Inspect pipeline includes
rendered model SQL, prediction/validation SQL and raw predictions. Existing snapshots
show validation job state too. All history remains bounded; retained records may
include replay and normalization duplicates. Model identity/prompt hash distinguish
runs. Java latency statistics are labelled separately.

Verification on isolated flink-workshop-upgrade (18084/18090):
- Real core scripts/smoke.sh passed including filter/windows/late/upsert and same-job
  worker recovery to Oslo 1224. Actual cluster version was 2.3.0.
- tests/feedback_smoke.py passed on the recompiled Java path with real Ollama, actual
  TaskManager assignments, same-job recovery and repeatable new shuffled events.
  The two known Java sample disagreements remained visible.
- tests/sql_feedback_smoke.py passed with real Gemma: all three SQL jobs assigned to
  TaskManagers, raw predictions, corresponding decisions, explicit failure on worker
  loss (no automatic retries), and successful new input after explicit resubmission.
  SQL sample also exposed unnecessary rewriting of appropriate sarcasm; this is not
  a perfect-classification claim.
- tests/sql_feedback_errors.py passed against the isolated HTTP double: malformed
  output persisted before validation, error routing, and HTTP 503 exposed as a failed
  job with exceptions rather than a fabricated result row.
- Full browser fixture suite passed 14 tests (three opt-in live tests skipped), with
  all slides at both sizes. Real SQL deck test passed: submit jobs, continuous shuffle
  beyond a full corpus cycle, pause, observe new-run results and inspect raw output.
  The new architecture and populated live checkpoint screenshots were reviewed.
- Initial migration failures (ParameterTool package, required ON CONFLICT and rejected
  model metadata) were fixed before the successful reruns. Initial browser launch
  lacked bundled Chromium; reruns used installed Chrome. Python/JS syntax, Compose
  validation and git diff --check passed.

Main handoff: Flink reports 2.3.0, one TaskManager, four free slots and no running
jobs. Both sources are paused. Main Kafka was never reset; 96 comments/outcomes/
decisions remain, and feedback-predictions is empty. The prior Java/routing jobs were
saved and stopped; both savepoints were verified under the retained checkpoint
volume's pre-2.3 directory. .local/pre-2.3-savepoints.json records their paths. No
cross-version restoration was attempted or claimed. Reload the deck, Run inference
(SQL default), Run SQL, then explicitly start comments. Old records stay visible.

A final five-check feedback browser fixture run passed after adding explicit SQL/Java
selection and failed-provider inspector assertions (the already-passed live check was
skipped in this fixture run). SQL literal escaping/statement boundary checks passed
with apostrophes, semicolons and comment markers in a model name.

The disposable upgrade stack, HTTP fixture, network and both test volumes were
removed after verification. The main workshop remains running at its usual ports.


## Explicit JSON null validation fix, 2026-11-30

The user reported feedback-06 ("The moon looks beautiful tonight.") consistently
routing to error. Stored raw predictions correctly had relevant=false,
inappropriate=false, category=other and sanitized_text=null. The validation query's
JSON_EXISTS guard incorrectly rejected this valid response: Flink 2.3 returns false
for explicit JSON null. Direct SQL probes also showed that strict paths and array
WRAPPER alone do not distinguish null from missing in this implementation.

06-validation-tables.sql now extracts sanitized_text through a wildcard over a
one-element array. JSON_QUERY preserves explicit null as [null], missing as [],
objects as [{}] and arrays as [[]]. Irrelevant feedback must contain actual JSON
null; relevant feedback still needs nonblank extracted text. Raw predictions and
model judgments are unchanged. This also closes acceptance of objects/arrays that
JSON_VALUE had converted to SQL NULL.

New tests/sql_validation_smoke.py injects 15 deterministic, explicitly test-labelled
raw predictions into a dedicated stack and runs actual validation/routing jobs. It
checks explicit null, missing fields, literal "null", arrays, objects, numeric values,
irrelevant text, relevant missing/null/blank text, valid original/rewritten feedback,
missing flags, invalid categories and malformed JSON. The old query failed; the new
query passed all cases with actual TaskManager assignments and no model calls.
Compose validation and git diff --check passed. No browser rerun was needed because
no browser files changed. The earlier live model smoke had allowed structural error
rows, so it did not catch this regression; the deterministic contract test now does.

Installed by replacing only validation job e280c0de9d1065f91dc317ba4f385805 with
1e95e2bd0f1164b6df411b2fa1d97d40, replaying retained predictions. Inference
ac3a8d378feab06930e32b253d43575b and routing 5c0d28b528f7a59403bb7f184e350bd1
remained running with unchanged IDs. Raw prediction count stayed 120 before/after;
no new model calls were made and the source remained paused. The screenshot event
comment-4dc4b4c919d7-2 now has status=ok, route=irrelevant, sanitized_text=null,
as do the other sampled feedback-06 events. Historical error outcomes remain in
Kafka; corrected validation records update the delivery view without editing raw
model responses.

The disposable null-regression test stack, network and test volumes were removed
after verification; the corrected main demo remains running.


## Quiet observation refresh, 2026-11-30

The user reported flashing controls while observing. AI and core checkpoint polling
had been disabling/re-enabling all buttons and swapping in a loading message on each
GET; source status polling also disabled its buttons. Core checkpoints additionally
animated the output background when counts increased.

Background polls now keep controls and status stable until a result arrives. Explicit
manual actions retain their loading feedback and duplicate-submission guards. A new
manual action supersedes a pending background read via AbortController; stale/canceled
responses cannot overwrite newer state. Pausing observation cancels the pending read,
and comments can still be paused during a slow job action. Source status uses the same
request-ownership behavior. The blue output pulse has been removed.

The small dom.js helper retains unchanged table content and avoids replacing unchanged
summary text. Changed tables are assembled before replacing their content. Expected
label toggles, real new data and failures still update normally. Vendored assets and
runtime/backend code were not changed.

Validation: 15 browser checks passed (two opt-in mutating live tests skipped), including
four new slow-poll regression cases, explicit actions, paused observation, source controls,
error/stale behavior, safe text rendering and populated layouts at both sizes. The new
checks verify enabled controls during polling, unchanged row identity, manual actions
during delayed reads, rejection of stale responses and cancellation on pause. JavaScript
syntax, Compose validation and git diff --check passed. No Flink job smoke rerun was
needed for this browser-only change.

A read-only Chrome check against the running main deck observed four real snapshots
with zero button-disable flashes and zero POST requests. No running jobs, model calls
or source settings were changed. Reload the deck once to load the new JavaScript.

## Newcomer slide review, 2026-11-30; verification resumed 2026-12-01

Reviewed all 37 original slides in local Chrome as a Kafka-familiar developer new
to Flink. The review notes are in docs/SLIDE-REVIEW.md. Most core slides needed
visual explanations of relationships rather than less text. The AI architecture
slides combined too many topics and needed splitting.

The deck now has 48 slides. Editable, accessible inline SVG diagrams explain Kafka
and Flink roles, keyed state, operator/slot allocation, event time, window membership,
watermark progress, upsert history versus current state, and checkpoint recovery.
New bridge slides explain demo controls, SQL definitions versus a continuous job,
and the relationship between GROUP BY and sink keys. Window SQL has adjacent
annotations for TUMBLE, DESCRIPTOR and GROUP BY.

The AI section separates routing policy, three SQL jobs and Kafka boundaries,
Modelfile setup, the SQL HTTP connection, optional Java inference, bounded async
capacity, and interpretation of model output versus SQL delivery. The observed
sarcasm example illustrates an unnecessary model rewrite that SQL does not deliver.
Presenter guidance preserves the three-hour core agenda and optional AI extension.
Existing demo hooks, runtime SQL and vendored framework assets were not changed
by this presentation review.

Verification before interruption: 19 browser checks passed, with two opt-in
mutating live checks skipped. This included demo controls, observation, populated
layouts and all 48 slides at 1440x960 and 1280x800. After the last diagram/SQL
annotation refinements, the slide suite was rerun. On resumption its saved
test-results/.last-run.json reports passed with no failed tests, and both viewport
directories contain all 48 slide captures. Final screenshots of the refined time,
SQL and Modelfile slides were also visually inspected. Navigation capture recorded
zero mutation requests. Compose configuration and git diff --check passed.

The required fresh-stack runtime smoke rerun was initially blocked on 2026-12-01
because Docker was unavailable. After the user started Docker, it passed on a new
isolated project, flink-workshop-review-check, with its own Kafka and checkpoint
volumes and Flink port 18085. The baseline was Flink 2.3.0, one TaskManager, four
free slots and empty topics. The test verified actual TaskManager assignments,
four filtered records, no window output before event-time advance, two correct
windows afterward, exclusion of late input from finalized windows, upsert totals
including the late order, and restoration of checkpoint 2 by the same totals job.
The recovered Oslo total reached 1224. All jobs were canceled by the test.

The temporary test containers, network and both volumes were removed afterward.
Existing project runtimes and data were not reset. Compose validation and
git diff --check also passed. Log: .local/slide-review/runtime-smoke.log.
The slide review, edits and required verification are complete; the runtime check
did not identify any further presentation changes.

## JVM compiler-module warning investigated, 2026-12-01

The warning from scripts/up.sh is reproducible in the read-only `flink list`
command called by scripts/status.sh. The running image's inherited
/opt/flink/conf/config.yaml includes five --add-exports flags for jdk.compiler,
but `java --list-modules` confirms that module is absent from its Java 17 runtime.
The JVM warns and continues; this is inherited image configuration, not a workshop
SQL or cluster-target misconfiguration. Apache documents the same JRE/JDK mismatch
in FLINK-37748 (that issue's fix concerns the Kubernetes operator).

The command succeeded and reported the workshop filter job RUNNING; the overview
reported Flink 2.3.0, one TaskManager, four total slots and zero failed jobs. No
runtime settings, jobs or data were changed, and no new smoke/browser run was
needed for this read-only investigation. The preceding fresh-stack smoke remains
the execution evidence. Leave the inherited JVM options intact for now.

## Opening for junior developers, 2026-12-02

The deck now has 52 slides. New revenue-question and consumer-loop diagrams bridge
familiar Kafka consumers to a Flink job, using the existing Oslo orders worth 120,
50 and 30. The definition now identifies Flink as a processing engine running as a
cluster alongside Kafka and separates developer choices from runtime responsibilities.
Continuous SQL appears on slide 8 with logical totals of 120, 170 and 200, followed
by the moved SQL lifecycle explanation. These examples describe logical results,
not live observations or a guaranteed count of physical sink records.

The execution slide explains only source, filter and sink. The former operator/slot
diagram is now a separate slots slide after the cluster snapshot. Notes explain
parallelism, slot sharing and the difference from Kafka partitions and CPU cores.
The outcome slide uses everyday language for time windows. README and the presenter
runbook allocate 25 minutes to the introduction and 10 to the cluster tour, keeping
exercise 1 at minute 35 and retaining the three-hour agenda. Review notes and
technical-source verification are updated. Runtime SQL, fixtures, controls and
vendored framework assets were unchanged, and every existing slide ID was retained.

Validation: Compose configuration and git diff --check passed. Four Chrome browser
checks passed, including all 52 slides at 1440x960 and 1280x800, accessible SVG labels,
bounded/stale snapshot handling and zero API mutations during navigation. New and
changed opening-slide captures were visually inspected, including the smaller size.
The initial sandboxed browser launch failed before executing tests; the approved
outside-sandbox rerun passed. Browser snapshot tests use fixtures and are distinct
from the following execution evidence.

The real smoke test passed on fresh isolated project
flink-workshop-opening-check-20261202, using separate volumes and Flink port 18085.
It verified actual TaskManager assignments, four paid outputs, windows waiting for
event-time progress, the correct two window results, exclusion of late input,
running totals including the late order, and restoration of checkpoint 3 after a
worker restart. The same job continued to Oslo 1224 and was canceled by the test.
Log: .local/slide-review/opening-runtime-smoke.log. The temporary containers, network
and both test volumes were removed after the successful run. Existing workshop
jobs, source settings and data were not changed by this validation.

## State durability and Kafka Streams slides, 2026-12-02

Added state-storage after why-state, and streams-state, checkpoint-barriers and
recovery-scope around the recovery walkthrough. The deck now has 56 slides. Working
state and checkpoint storage have separate roles; SQL aggregation creates managed
state, and recovery uses completed snapshots plus source positions. The barrier
diagram depicts an illustrative aligned checkpoint in Flink's internal dataflow.
The comparison covers typical Kafka Streams stores/changelogs and Flink coordinated
checkpoints, with logging and checkpointing qualifications. Notes cover standby
tasks, backend variations, and the distinction from exactly-once external effects.

The local-versus-production slide explicitly limits the demonstration to restarting
a TaskManager while the JobManager, Kafka and shared Docker volume survive. Durable
checkpoint storage outside the failed host, coordinator failover with persistent
metadata, retained input and replacement capacity are production design requirements,
not capabilities verified by this workshop. No runtime configuration or SQL changed.
Presenter guidance budgets about one minute early and four in the existing recovery
block; the three-hour agenda remains intact. Sources and review notes are updated.

Compose validation and git diff --check passed. Four fixture browser checks passed,
covering all 56 slides at 1440x960 and 1280x800, SVG labels, navigation without API
mutations and snapshot handling. The four new slides were visually inspected. Both
full-deck layout checks passed again after minor label shortening and acronym
clarification, and the final comparison/scope captures were inspected at both sizes.

The real smoke passed on fresh project flink-workshop-state-check-20261202 with
separate Kafka/checkpoint volumes and port 18085. It verified TaskManager execution,
filtering, window progress and late-data behavior, running totals, restoration of
checkpoint 2 by the same job after worker restart, and continued Oslo total 1224.
The test canceled its jobs. Log: .local/slide-review/state-runtime-smoke.log.
The disposable stack, network and both test volumes were removed after validation.
Existing workshop jobs, data and source settings were preserved.

## Vertical supporting slides, 2026-12-02

Reorganized the 56 content slides into 41 horizontal stops with eight vertical
stacks. Fifteen supporting slides now sit under their topic anchors. All existing
content IDs and named URLs are retained. Predictions, runnable demos, exercises,
time/watermark fundamentals and local recovery limits remain horizontal. Linked
Explore and Back to topic cues expose the branches; numbering uses h.v. Default
Reveal navigation makes arrows directional while Space traverses all content.
The presenter runbook documents the route. Vendored assets and runtime code are
unchanged. Leaf-slide layout tests now include nested sections.

Eight browser checks passed covering snapshot behavior, quiet observation and all
56 named slide links/layouts at 1440x960 and 1280x800, with no navigation mutations.
Focused tests cover vertical detail links, returning to the anchor, continuing
horizontally, direct nested URLs and stopping observation on vertical departure.
An initial focused test used an ambiguous heading selector; it was corrected to
scope the heading to the actual demo slide. Representative nested demo and recovery
captures were visually inspected. Compose validation and git diff --check passed.

The fresh flink-workshop-vertical-check stack used newly created Kafka/checkpoint
volumes and port 18085. The real smoke verified actual TaskManager execution,
filtering, window timing and late input, totals and restoration of checkpoint 2.
The recovered job continued to Oslo 1224. Log: .local/slide-review/vertical-smoke.log.
Both focused vertical-navigation checks passed after also marking the inactive-slide
button assertion includeHidden. Observation stops on vertical departure and does not
resume on return. The disposable test containers, network and both volumes were
removed. Main workshop jobs, data and source settings were preserved.
