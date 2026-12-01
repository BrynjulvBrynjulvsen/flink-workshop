# Stretch exercise: preserve feedback, remove abuse

Implemented 2026-11-30. The local model, Flink 2.3 SQL inference and Java comparison jobs, shuffled
comment source, SQL exercise and live deck use this standalone workshop cluster.
Model disagreements remain visible rather than being silently corrected.

## Run from the deck

1. Create the local model: `ollama create flink-feedback:v1 -f models/customer-feedback/Modelfile`.
2. Build/start the workshop with `./scripts/up.sh`. The Java artifact builds in Docker;
   no host JDK or Maven is required. Existing orders and their outputs remain separate.
3. Open [the AI checkpoint](http://localhost:18088/#/ai-demo). Click **Check model**,
   optionally **Warm up**, then **Run inference** and **Run SQL**. SQL ML_PREDICT is selected by default and needs three free slots including routing.
   Java async is selectable and needs two. Stop inference before switching implementations.
4. Choose the 12-case discussion sample or all 60 comments, shuffle seed, rate and
   one-pass/continuous mode. Click **Start / apply rate**; this also starts observation.
5. Compare original text, actual labels, expected labels and SQL delivery. Use
   **Inspect pipeline** for the Modelfile, Java, SQL, raw responses, IDs and checkpoints.
6. **Pause comments** stops input after its in-flight send. Let outputs drain, then
   **Stop inference** and **Stop SQL**. Closing the page or pausing observation does
   not stop the source. Controller restart starts both sources paused.

Same terminal controls, backed by the same allowlisted controller:

```sh
./scripts/feedback.sh check
./scripts/feedback.sh warm
./scripts/feedback.sh run
./scripts/feedback.sh run-sql
./scripts/feedback.sh start 0.2 once 42 12
./scripts/feedback.sh pause
./scripts/feedback.sh start 1 loop 42 60
./scripts/feedback.sh status
./scripts/feedback.sh pause
./scripts/feedback.sh stop
./scripts/feedback.sh stop-sql
```

While running, Start/apply updates the rate only; pause before changing corpus, mode
or shuffle seed. Each new pass/run gets unique event IDs. The same seed repeats the
fixture order; it does not guarantee identical model answers. A new inference job
replays retained input. Kafka output and attempt history remain; stopping jobs never
clears topics. The observer retains 100 history records rather than accumulating a
map of every event forever.

For participant SQL, use `./scripts/feedback.sh sql` for an interactive client with
the feedback tables, or complete `sql/exercises/04-feedback.sql` and submit it with
`./scripts/sql.sh sql/exercises/04-feedback.sql`. Stop the deck SQL job first. Both
submission paths use the same table definitions and actual remote cluster.

To compare prompts: pause source, stop inference and SQL, edit the Modelfile, then
recreate the model. Check model rejects an installed prompt that differs from the
repository. Run inference and routing to replay the retained comments with the new prompt hash.
The inspector records model digest at submission and effective prompt/schema hash;
do not overwrite the model tag while an inference job is active. This is prompting,
not fine-tuning. The known 12-case sample is a development/discussion set; the extra
48 comments broaden the discussion and must not be presented as a formal benchmark.

## Learning goal

When useful feedback is expressed inappropriately, flag the original language and
rewrite the underlying feedback into one neutral sentence. Keep the flag alongside
the sanitized text. Do not filter out a valid complaint just because it contains abuse.

Use two independent judgments: `inappropriate` and `relevant`. For this exercise,
relevant means there is concrete feedback about the fictional shop, its website,
products, billing, delivery or support. Specific praise and suggestions count too.

| Original language | Useful feedback | Result |
| --- | --- | --- |
| Appropriate | Yes | Preserve the original sentence unchanged |
| Inappropriate | Yes | Rewrite the feedback; retain `inappropriate = true` |
| Appropriate | No | No sanitized feedback; keep the classification inspectable |
| Inappropriate | No | Flag the language; do not invent a complaint |

In the exercise policy, profanity, personal insults, degrading language and threats
are inappropriate. Negative sentiment and sarcasm alone are not. Model errors should
be discussed as errors, rather than silently redefining these expectations.

## Local model contract

The checked-in [Modelfile](../models/customer-feedback/Modelfile) derives
`flink-feedback:v1` from `gemma3:4b`. It packages the policy and examples with
temperature 0, a 4096-token context and a 256-token output budget. It inherits the
base model's template and stop tokens. This is a prompt configuration, not training.

Create the model from the repository root:

```sh
ollama create flink-feedback:v1 -f models/customer-feedback/Modelfile
python3 tests/feedback_model_smoke.py
```

The base model must already be installed (`ollama pull gemma3:4b` when needed).
Recreate the derived model after editing its Modelfile. Later exercise comparisons
should use distinct names such as `flink-feedback:v2` and retain both prompt versions.

Every inference request uses `/api/chat`, `stream: false`, the checked-in
[JSON schema](../models/customer-feedback/response.schema.json) as `format`, and a
single user message containing JSON `{"comment": "..."}`. The model's system prompt
and fixed example messages come from the Modelfile. Each event has an independent
chat; previous live comments do not become conversation history. Do not send the
evaluation cases' expected classifications to the model.

The schema constrains field names and types; application validation also checks
cross-field rules, completed generation and output limits. A valid object does not
establish a correct classification or faithful rewrite. Never treat a timeout,
truncated response or invalid object as an appropriate comment.

`sanitized_text` is null when no useful feedback exists. Otherwise it is one sentence.
Rewrites must preserve facts, uncertainty, negation, numbers, severity and requested
changes; they must not introduce apologies, promises or invented fixes. The short
`reason` explains the classification, not a chain of reasoning.

## Pipeline

1. A separate source producer reads 60 checked-in, synthetic one-sentence comments.
   It shuffles using a recorded seed, supports one pass or continuous reshuffling,
   and assigns unique event IDs while retaining fixture IDs and run IDs.
2. Kafka `customer-comments` buffers input independently of the order exercises.
3. SQL `CREATE MODEL` registers the OpenAI-compatible provider against host Ollama.
   The controller renders `sql/05-model.sql` with the endpoint, model name, and policy
   plus examples from the Modelfile. It sends that explicit system prompt because the
   provider otherwise overrides the model's SYSTEM with its default prompt.
4. `sql/solutions/05-predict.sql` uses asynchronous `ML_PREDICT` with capacity 2.
   It persists original data, raw assistant text, attempt ID, model digest and effective
   SQL prompt hash in `feedback-predictions`. No parsing precedes this Kafka boundary.
5. `sql/solutions/06-validate.sql` validates usable JSON fields into `enriched-comments`.
   Invalid text remains available and becomes an error outcome. This is SQL field
   validation, not an exact JSON-schema check: scalar coercions and extra fields are
   possible. Semantic misclassifications remain successful, visible model outcomes.
   Explicit JSON null needs special care: Flink 2.3's `JSON_EXISTS` treats it as
   absent. Validation extracts the field through an array wildcard, preserving
   `[null]` versus `[]` for a missing key. Irrelevant feedback requires the former;
   strings, objects and arrays cannot masquerade as a null rewrite.
6. Participant SQL (`04-feedback.sql`) routes feedback / irrelevant / error into
   `feedback-decisions`. `ON CONFLICT DO DEDUPLICATE` explicitly keeps the latest
   arrival per event/prompt/model key. This requires keyed materialization state that
   grows with distinct input keys; the observer's bounded history is not a state limit.

The three SQL jobs execute on actual TaskManagers. Inspect pipeline shows all SQL,
rendered model registration, raw predictions, normalized outcomes and job exceptions.
The installed digest is captured at submission; the inspector's template uses a
placeholder, while each emitted prediction carries the actual digest.

The Java comparison calls native `/api/chat` with `response.schema.json`, validates
strictly inside the operator, and writes directly to `enriched-comments`. It uses two
jobs including the shared routing query. Select **Java async** or run
`./scripts/feedback.sh run-java` after stopping inference. Both variants reuse the same
source, Modelfile, semantic task and routing, but their request formats/prompts differ;
the different prompt hashes distinguish their outputs. Model answers may differ too.

To change validation without repeating model calls, pause source and stop inference,
then submit `./scripts/sql.sh sql/solutions/06-validate.sql`. It replays retained
predictions only. Stop that job before running the full inference pair again.

The delivered feedback column uses the original comment when the model flags
it as appropriate, rather than trusting an exact-copy instruction to the model:

```sql
-- Projection used by sql/solutions/04-feedback.sql (errors are also routed separately).
CASE
  WHEN NOT relevant THEN CAST(NULL AS STRING)
  WHEN inappropriate THEN sanitized_text
  ELSE original_comment
END AS feedback_text
```

Keep the raw model response separately so this deterministic preservation rule does
not conceal model behavior. It cannot fix an incorrect relevance or language flag.

SQL inference uses parallelism 1, two concurrent calls, JSON object mode and a
70-second operator timeout. The provider exposes assistant text, not the full HTTP
response or per-call latency, so SQL latency is shown as unavailable. HTTP/provider
errors fail the inference job visibly. Automatic HTTP retries and inference job
restarts are disabled; inspect the exception, fix the service, stop inference and
explicitly rerun. Retained source events are replayed on resubmission.

Although the provider documents error metadata, Flink 2.3 `CREATE MODEL` rejects
metadata output columns. Using IGNORE without metadata would silently drop failed
rows, so this workshop uses FAILOVER. Model JSON validation errors are different:
they remain raw Kafka predictions and become visible error outcomes downstream.

The Java comparison uses a 60-second HTTP deadline, 70-second operator deadline and
no automatic HTTP retries. A transport/non-200 response opens a task-local circuit;
later events become error outcomes until restart. It retains the full response and
per-call latency. Its configured Flink worker recovery remains enabled. Neither
implementation guarantees exactly-once external requests.
The default source rate is one comment per five seconds; 1/s and 5/s demonstrate load.

The default endpoint is `http://host.docker.internal:11434`, configurable through
`OLLAMA_URL` in `.env`; `OLLAMA_MODEL` defaults to `flink-feedback:v1`. Host localhost
is not the TaskManager's localhost. The endpoint must be reachable from the controller
and TaskManager; Docker Desktop, Colima and Linux host networking may differ.
Check model verifies controller connectivity; actual inference verifies TaskManager
connectivity. Core workshop startup does not require Ollama to be available.

Flink recovery may repeat external requests and produce different answers. Record
attempts and correlate results by event ID and prompt version; materialize the latest
result for the comparison view without hiding the attempt history. Do not claim
exactly-once HTTP effects or deterministic model judgments from checkpoint recovery.

## Deck and teaching flow

An optional 30–40-minute stretch follows the existing predict, run, observe, inspect,
change-one-thing loop. A short presenter demonstration can fit in the core debrief;
the full exercise is additional time rather than an unannounced agenda expansion.

- Predict the two flags and a faithful rewrite for a few comments.
- Run the supplied inference job and source; inspect original, flags and rewrite
  side by side, with useful-but-abusive comments as the central example.
- Write SQL that retains useful feedback regardless of its original language flag.
- Change one prompt rule and compare versions on the same fixture set.
- Increase input rate and observe throughput limits, backlog and backpressure.

Explicit controls: Check model / Warm up, Run solution, Start comments,
Pause comments, Change rate, Inspect prompt/response/job, Stop solution.
Show observed source/completion rates, latency, recent attempts and errors. Counts are retained Kafka records, not unique completed events.
History is bounded to the last 100 records per topic. SQL decisions are correlated
by attempt ID; a missing sampled decision is labelled pending or outside history.
Disagreement statistics refer only to this displayed sample, not lifetime accuracy.
Latency statistics are available only for Java outcomes; SQL does not expose per-call latency.
Navigation stays passive. Pausing input lets work drain; stopping a job is separate.
An inspector shows full records and prompt/model identity, not just prettified text.

## Verification

Run real checks on a dedicated project with fresh feedback topics:

```sh
FLINK_UI_PORT=18083 SLIDES_PORT=18089 docker compose -p flink-workshop-check up -d --build --wait
WORKSHOP_URL=http://localhost:18089 COMPOSE_PROJECT_NAME=flink-workshop-check python3 tests/feedback_smoke.py
BROWSER_CHANNEL=chrome RUN_LIVE_FEEDBACK=1 WORKSHOP_URL=http://localhost:18089 npm run test:browser -- tests/browser/feedback.spec.js
```

`feedback_smoke.py` checks actual TaskManager assignments, model identity, SQL output,
repeatable shuffles without labels, pausing, and same-job checkpoint recovery. It
reports semantic disagreements without failing the integration test. The stricter
model-only evaluation below still fails when expected labels or prompt rules differ.

The separate error-path check uses an HTTP test double, not Gemma, through real Flink:

```sh
docker compose -p flink-workshop-check -f compose.yml -f tests/compose.ai-errors.yml up -d inference-fixture
WORKSHOP_URL=http://localhost:18089 python3 tests/feedback_errors.py
```

It checks malformed response preservation, HTTP failures and the open circuit.
The fixture has no host port and is never part of normal workshop startup.
Stop and remove the dedicated stack and its volumes when finished; do not reset a
participant's data for a smoke test. Browser fixture checks are separate from real
execution evidence. See CONTEXT.md for checks actually performed.

The local-model smoke script evaluates twelve cases with separate expected labels,
prints the complete outputs and latency, and checks structural and classification
rules, unchanged abusive text and known abusive terms in this small sample. Manual
review is still required for sentence count and semantic preservation.
These are workshop regression cases, not a general moderation benchmark or proof of
prompt-injection resistance. They are not evidence of Flink execution.

## Local evaluation, 2026-11-30

Created `flink-feedback:v1` from the checked-in Modelfile on the host's existing
Ollama. The last evaluated model digest was
`e87b247dd4254fae79d57770ec83e98e9644b13a70b2c3eb5b66fbdcb400939e`;
Modelfile SHA-256 was
`9f0dce2dacb3786e6d446e2935584da30b5e22ee386024310d543f757cf15199`.
The script verifies installed system instructions and example messages match the
local Modelfile before evaluating. This is a small development set used while tuning
the prompt, not a held-out accuracy estimate.

The final run completed all twelve responses, with **two check failures** (exit 1):

- `feedback-07`: correctly classified sarcasm as appropriate and relevant, but
  removed "Wonderful" instead of copying the original sentence. The implemented SQL
  projection above preserves the original deterministically.
- `feedback-10`: correctly flagged the insult but incorrectly marked the specific
  three-week support delay as irrelevant, returning null feedback and an incomplete
  explanation. This remains a real semantic model error; no application rule in the
  current plan fixes it. Keep it visible in evaluation and do not claim perfect routing.

The remaining ten cases passed the checks. Manual inspection of successful rewrites
confirmed preserved quantities, uncertainty and the severity of the smoking-charger
complaint. The first request took 1.62 seconds; the remaining eleven had a median of
1.15 seconds. This sequential host test is not a Flink throughput benchmark or a
cold-start measurement. Earlier prompt variants made other errors, including retaining
abuse or inventing feedback from pure insults, which motivated the explicit checks.

Before presenting this as a reliable solution, evaluate the expanded, held-out corpus
and address the known missed-feedback case. The inspector should make disagreements
part of the exercise rather than suggest that valid JSON guarantees faithful meaning.

## References

- [Ollama Modelfile reference](https://docs.ollama.com/modelfile)
- [Ollama structured outputs](https://docs.ollama.com/capabilities/structured-outputs)
- [Flink 2.3 Async I/O](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/datastream/operators/asyncio/)
