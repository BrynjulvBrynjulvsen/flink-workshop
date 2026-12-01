# Flink 2.3 migration

The workshop moves from Flink 1.20.3 / Kafka connector 3.4.0-1.20 to
Flink 2.3.0 / Kafka connector 5.1.0-2.3, with the OpenAI model provider 2.3.0.
All processing continues on the standalone JobManager/TaskManager cluster.

Execution plan:

1. Build the pinned runtime and recompile the Java comparison job.
2. Validate the existing SQL exercises, actual task assignments and recovery on
   the isolated `flink-workshop-upgrade` project (ports 18084/18090).
3. Add SQL model registration and ML_PREDICT against local Ollama. Retain raw
   predictions in Kafka before validation, and preserve visible model mistakes.
4. Integrate explicit SQL/Java selection and inspection in the existing deck.
5. Run real inference, malformed-output/HTTP-failure checks and browser checks.
6. Update setup and presenter instructions and record the verified handoff.

The original 1.20 cluster was not a validation target. Its jobs were saved and
stopped only after validation; its data was retained. A major-version replacement does not automatically restore those running
jobs. Core recovery tests verify recovery within 2.3, not 1.20-to-2.3 state migration.

Sources: [Apache releases](https://flink.apache.org/downloads/),
[model provider](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/connectors/models/openai/),
[Ollama compatibility](https://docs.ollama.com/api/openai-compatibility).

## Completed verification

- Pinned runtime and rebuilt Java JAR compile; ParameterTool moved to
  `org.apache.flink.util.ParameterTool`.
- Real core smoke test passed on Flink 2.3: TaskManager assignment, filter, windows,
  lateness, keyed totals and same-job checkpoint recovery to Oslo 1224.
- Java/Ollama integration passed, including checkpoint recovery and new input.
- SQL/Ollama integration passed: three actual TaskManager jobs, raw predictions,
  SQL validation/routing, completed checkpoint, visible failure on worker loss and
  explicit resubmission processing new input.
- A separate HTTP fixture verified malformed output retention/error routing and
  visible FAILED inference on HTTP 503. This is not model-quality evidence.
- Browser fixture checks passed, including all 37 slides at 1440×960 and 1280×800.
  A real Chrome test ran the SQL pipeline, continuously shuffled the source, paused
  it and inspected actual Gemma results. Screenshots were visually reviewed.

## Current handoff

The main stack now runs Flink 2.3.0 at the existing ports 18082/18088. Four slots
are free and both sources are paused. Kafka and checkpoint volumes were retained;
the existing 96 comments, 96 outcomes and 96 decisions remain. The SQL raw-prediction
topic is new and empty. Starting inference replays retained comments.

The previous Java inference and routing jobs were saved and stopped before replacing
the runtime. Savepoints remain under `/opt/flink/checkpoints/pre-2.3` in the existing
checkpoint volume. The local manifest is `.local/pre-2.3-savepoints.json` (ignored by
Git). They were not restored into 2.3; this change makes no cross-version state
migration claim. They are recovery artifacts, not automatically running jobs.

Reload the deck, choose SQL ML_PREDICT (the default), then Check model → Run inference
→ Run SQL → Start / apply rate. SQL uses three slots; Java comparison uses two.
Provider errors leave SQL inference FAILED with inspectable exceptions and no
automatic retry. Fix the service, stop inference and explicitly rerun. Invalid model
JSON stays visible as an error outcome. See AI-STRETCH.md for the full comparison.

## Reproducing SQL checks

Use a fresh dedicated project; never reset participant data to satisfy a test.

```sh
COMPOSE_PROJECT_NAME=flink-workshop-upgrade FLINK_UI_PORT=18084 SLIDES_PORT=18090 docker compose up -d --build
COMPOSE_PROJECT_NAME=flink-workshop-upgrade WORKSHOP_URL=http://localhost:18090 python3 tests/sql_validation_smoke.py
COMPOSE_PROJECT_NAME=flink-workshop-upgrade WORKSHOP_URL=http://localhost:18090 python3 tests/sql_feedback_smoke.py
docker compose -p flink-workshop-upgrade -f compose.yml -f tests/compose.ai-errors.yml up -d inference-fixture
COMPOSE_PROJECT_NAME=flink-workshop-upgrade WORKSHOP_URL=http://localhost:18090 python3 tests/sql_feedback_errors.py
BROWSER_CHANNEL=chrome WORKSHOP_URL=http://localhost:18090 npm run test:browser
```

The integration tests leave retained input/output and stop the jobs they start.
The fixture is only for error-path verification and is never in normal startup.
