# Flink workshop

A three-hour, SQL-first practice session for developers who know Kafka and basic SQL.
All exercises run on a **standalone local Flink 2.3.0 cluster** in Docker: SQL Client submits
to the JobManager, and TaskManager processes execute the jobs. No host JVM, embedded
MiniCluster, cloud account, or other workshop runtime is required.

## Start here

1. Follow [SETUP.md](SETUP.md) before the session.
2. Open the [slides](http://localhost:18088) and [Flink dashboard](http://localhost:18082).
3. Work through [the guided exercises](docs/EXERCISES.md).
4. Presenters use [the runbook](docs/PRESENTER.md), including predictions and expected results.

The optional [AI stretch exercise](docs/AI-STRETCH.md) streams shuffled synthetic
customer comments through SQL `ML_PREDICT` and local Ollama, then validates and routes them to deliver
useful feedback while retaining the original inappropriate-language flag. The
[AI deck checkpoint](http://localhost:18088/#/ai-demo) shows actual model mistakes,
expected labels, rewrites and SQL output. It requires the included Gemma 3 Modelfile
and local Ollama, separately from the core three-hour workshop. The Java Async I/O
implementation remains selectable for comparison. See [upgrade notes](docs/UPGRADE.md)
when moving an existing 1.20 workshop.

```sh
./scripts/up.sh
./scripts/sql.sh sql/solutions/01-filter.sql
./scripts/send.sh initial
./scripts/read.sh paid-orders
```

These are real streaming jobs. Closing a SQL Client after an INSERT leaves its detached
job running. Cancel it with `./scripts/cancel.sh JOB_ID` before submitting a replacement.

## Three-hour agenda

| Minutes | Activity | Result |
| --- | --- | --- |
| 0–25 | From Kafka consumers to Flink jobs and continuous SQL | Explain stateful processing and choose when it fits |
| 25–35 | Cluster tour and setup check | Find the TaskManager and slots |
| 35–60 | Filter demo and exercise 1 | Publish paid orders to Kafka |
| 60–90 | Event time demo and exercise 2 | Calculate revenue in ten-second windows |
| 90–100 | Break | |
| 100–125 | Late arrivals and exercise 2 extension | Explain when a window closes |
| 125–150 | Updating tables and exercise 3 | Maintain one running total per region |
| 150–170 | Checkpoints and exercise 4 | Recover state after TaskManager restart |
| 170–180 | Debrief and next steps | Explain correctness and operational limits |

## One setup for slides and exercises

`compose.yml` owns a Kafka broker, topic initialization, JobManager, TaskManager,
SQL Client, SQL Gateway, demo controller and slide server. Nothing connects to `kafka-workshop` or another
project's network. Host ports bind to loopback. Kafka is accessible within this Compose
network only. There are no globally named containers or external volumes/networks.

The editable Reveal.js deck uses the theme, navigation and module helpers from
[kafka-demo](https://github.com/BrynjulvBrynjulvsen/kafka-demo), and the teaching loop
from [kafka-lessons](https://github.com/BrynjulvBrynjulvsen/kafka-lessons).
A small vendored snapshot makes this checkout self-contained. See
[framework provenance](docs/FRAMEWORK.md) for source revision and updates.
The older [Kafka workshop](https://github.com/BrynjulvBrynjulvsen/kafka-workshop)
is background reading, not a prerequisite.

## Keep the source streaming

On any slide, open **Source stream** near the top right. Choose **1, 5 or 20 events/s**
and click **Start stream**. On a checkpoint slide this also starts live observation.
Run the filter, window or totals solution to watch results keep arriving. **Apply rate**
changes the existing producer; **Pause stream** finishes the in-flight send and stops
new input. The source continues across slide navigation, browser closure, and SQL job
cancellation until explicitly paused. The controller starts paused after a restart.

The same controls are available from a terminal, with no host Python installation:

```sh
./scripts/seed.sh start 5
./scripts/seed.sh start 20   # Change the running producer's target rate
./scripts/seed.sh status
./scripts/seed.sh pause
```

Orders have unique IDs, current UTC timestamps, Oslo/Bergen/Trondheim regions and
varying amounts. Every fifth order is cancelled; every seventh has an event timestamp
two seconds behind its arrival. The target rate is bounded by broker acknowledgments.
Ten-second windows keep closing as event time advances, with the existing five-second
watermark delay. Pausing the source can leave the newest window waiting for progress.

Continuous and staged demos use the same `orders` topic and SQL files. Once continuous
orders are present, the deck replaces the fixed expected totals and refuses additional
staged fixture sends through its controls. To return to exact fixture exercises, pause
and explicitly reset your workshop with `./scripts/reset.sh --delete-workshop-data`.
Pausing alone does not remove events, roll back watermarks or reset running totals.
On-slide IDs are shortened for readability; the inspector shows the full records.

Observation keeps the latest 100 input/output records and incrementally maintains
latest upsert values per key, including keys absent from recent history. It continues
past 1,000 events and reconstructs its observations after controller restart.

## Present solutions from the deck

Open a checkpoint slide: **Paid orders**, **A window waiting for progress**,
**After the window closes**, **Running revenue per region**, or **A worker restart**.
The on-slide flow follows the presentation pattern in
[kafka-migration-demo](https://github.com/BrynjulvBrynjulvsen/kafka-migration-demo):
input, actual processing state and observed output stay visible while presenting.

- **Run solution** submits the checked-in solution SQL to the actual local cluster.
- **Send initial / advance / late / recovery** publishes the corresponding fixture.
- **Observe live** refreshes every two seconds after each completed request. **Refresh** takes one sample.
- **Inspect SQL** opens the solution, shared table DDL, Kafka keys/offsets/history, and job/checkpoint metadata.
- **Stop solution** cancels the matching deck job. Retained Kafka data stays intact.

Follow the checkpoints in order, stop the previous solution before starting the next,
and send each fixture once. The controller rejects an already-active solution or
fixtures already present in input. A new job reads retained input from the beginning
and adds to retained output. The terminal workflow remains available and shares these
same topics. Deck controls identify only their named jobs; they do not cancel jobs
submitted from a participant's terminal. See [presenter flow](docs/PRESENTER.md).

Observation stops when you leave a checkpoint or a request fails. Navigation never
starts a job or sends events. The worker restart stays an explicit terminal command;
the deck shows the restored checkpoint and sends the recovery fixture afterward.
No Docker socket, arbitrary command execution, or data-reset endpoint is exposed.

## Project map

- `sql/00-tables.sql`: remote target, source, sinks and checkpoint settings.
- `sql/exercises/`: editable starting points; `sql/solutions/`: complete demo SQL.
- `data/`: deterministic orders, watermark advancement, late and recovery records.
- `scripts/`: explicit startup, submission, production, observation and cancellation.
- `slides/index.html`: narrative, exercise prompts, speaker notes and command demos.
- `slides/js/slides.js`: explicit, read-only cluster snapshots.
- `slides/js/demos.js`: on-slide solution controls and optional live observation.
- `docker/demo-api/`: allowlisted SQL submission and bounded Kafka inspection.
- `docs/`: participant exercises, presenter runbook and evidence limits.

## Validation

`tests/stream_smoke.py` verifies continuous production through real Flink on a fresh
dedicated stack, including more than 1,000 events, automatic window closure, keyed
totals, rate changes, pause/resume and observer reconstruction after restart. Run it
separately from the staged smoke tests, since all three require fresh input.


```sh
docker compose config --quiet
./scripts/smoke.sh     # Requires a fresh workshop; runs real jobs and recovery checks.
python3 tests/demo_smoke.py  # Also needs fresh data; tests the deck API and recovery.
npm ci
npx playwright install chromium
npm run test:browser   # Fixture checks of layouts, demo actions, observation and errors.
```

Both real smoke checks require separate fresh input/output topics. Do not run them
back-to-back without explicitly resetting a dedicated test stack. They leave fixture
data and cancel the jobs they create. The smoke check requires Python 3 on the host, but the workshop itself requires only
Docker Compose, a POSIX shell and a browser. It refuses a cluster with active jobs or
existing input data. The default browser checks use fixtures. The opt-in real browser test runs after
`demo_smoke.py` on that same staged test stack:

```sh
RUN_LIVE_DEMO=1 WORKSHOP_URL=http://localhost:18089 npm run test:browser -- tests/browser/live.spec.js
```

Use the actual test-stack URL (18089 is an example). See
[CONTEXT.md](CONTEXT.md) for the verification actually performed.

Stop containers with `docker compose down`. Kafka and checkpoints remain in named
volumes. To start over, explicitly run `./scripts/reset.sh --delete-workshop-data`.
This deletes only this Compose project's data, including any work you added to it.
