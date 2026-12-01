# Local setup

## Before the session

Install Docker with Compose v2 (Docker Desktop, Colima or a Linux Docker daemon),
a terminal with Bash, and a text editor. Allocate roughly 8 GB RAM and 4 CPUs to
Docker as a starting point. Allow disk space and internet access for the initial
image and connector downloads. No host Java, Gradle, Kafka, Flink or Node installation
is needed to participate. On Windows use WSL2 and run these commands in its shell.

Clone this repository, enter its directory, then run:

```sh
./scripts/up.sh
```

Keep the `sql`, `data`, `slides`, `docs` and `scripts` directories present: Compose mounts them.
The first build downloads Flink, its Kafka SQL connector and the Python demo controller dependencies. Once images
are cached, slides and exercises need no external network. The pinned teaching
baseline is Flink 2.3.0 / Java 17, Kafka SQL connector 5.1.0-2.3 and Kafka 7.8.6.
The runtime also includes the Flink OpenAI model provider 2.3.0 for local SQL inference.

Open:

- Slides: <http://localhost:18088>
- Flink dashboard: <http://localhost:18082>

The dashboard must show **one TaskManager and four available slots** before jobs run.
`./scripts/status.sh` prints the same cluster inventory and job list. The cluster slide can request a read-only JobManager snapshot with **Refresh cluster**.
Checkpoint slides also run solution SQL through the SQL Gateway, send fixtures and
inspect Kafka output. See README for the controls.
Slide navigation does not submit SQL or send records.

For port conflicts, copy `.env.example` to `.env` and change the host ports.
Docker Compose reads this file. The slides' cluster snapshot uses a same-origin proxy,
so it still works with changed ports; open the dashboard at your configured port.
Containers use `kafka:9092` and `jobmanager:8081`, never host `localhost` addresses.

## First job

```sh
./scripts/sql.sh sql/solutions/01-filter.sql
```

The client prints a Job ID. Check **Running Jobs** in the dashboard and open
`01-paid-orders`. Its task details must show execution on the registered TaskManager.
The client JVM plans and submits SQL; it does not run the processing tasks locally.
The explicit `execution.target = remote` setting prevents a silent local fallback.

In a second terminal:

```sh
./scripts/read.sh paid-orders
```

In the first terminal:

```sh
./scripts/send.sh initial
```

Expect four output rows with amounts 120, 80, 50 and 30, and no cancelled order.
Ctrl+C stops the observer, not the Flink job. Cancel the job with the Job ID:

```sh
./scripts/cancel.sh JOB_ID
```

If you ran this setup check before the session, reset the workshop so the first
exercise has clean input and output topics:

```sh
./scripts/reset.sh --delete-workshop-data
```

## Continuous source

After starting the stack, use the deck's **Source stream** control or
`./scripts/seed.sh start 5`. Pause with `./scripts/seed.sh pause`; check status with
`./scripts/seed.sh status`. The producer uses the same internal Kafka listener and
source schema as the exercises. It stays paused on controller startup and does not
require host Python. See README for rate controls, event mix and the reset needed
before returning to the staged fixtures.

## Editing SQL

Run `./scripts/sql.sh` for an interactive SQL Client with the tables already created.
`SHOW TABLES;`, `DESCRIBE orders;` and `EXPLAIN SELECT * FROM orders;` are useful.
Exit with `QUIT;`. Each client uses a fresh in-memory catalog, so the initialization
file creates the tables each time. Kafka records and existing jobs outlive the client.

Alternatively edit a file under `sql/exercises/` and submit it with `scripts/sql.sh`.
The initial scaffolds only describe/explain tables until you add an INSERT.
All queries read the retained input from the beginning. A second submission creates
a second job; it does not replace the first. Use one job at a time during the exercises.
Do not change the workshop topic's single partition: it keeps the watermark examples
reproducible. Multi-partition behavior is discussed in the debrief.

## Troubleshooting

| Symptom | Check |
| --- | --- |
| Cannot connect to Docker | Start Docker and check `docker context show` |
| Image download fails | Network/proxy access to Docker Hub and Maven Central |
| No TaskManager | `docker compose logs --tail=100 taskmanager jobmanager` |
| Job waits for resources | Cancel earlier jobs; there are four slots total |
| Kafka connector not found | Rebuild with `docker compose build`; use the same custom image for all Flink services |
| Job fails decoding input | `docker compose logs --tail=100 taskmanager`; JSON errors deliberately fail rather than silently discard records |
| Window has no output | Send `advance` and wait for a periodic watermark; wall-clock waiting alone does not advance event time |
| Duplicate output | Check for concurrent jobs or repeated fixtures; every submission starts at earliest offsets |
| No checkpoint succeeds | Check TaskManager logs and the checkpoint volume permissions initializer |
| Snapshot says unavailable | Check `docker compose logs --tail=100 demo-api sql-gateway jobmanager`; then refresh |
| Fixture already present | Input includes this fixture (possibly a partial send). Inspect it before retrying; reset explicitly for deterministic counts |
| Solution already active | Observe it, or stop it before rerunning; terminal jobs remain independently managed |
| Flink stopped after Docker restart | Run `scripts/up.sh`; this session cluster has no JobManager HA, so resubmit lost jobs |

For a clean retry use the explicit reset command. It deletes the project's data and
checkpoints and cancels every job. `docker compose down` preserves volumes but does
not promise to recover a lost session JobManager's job graph.

## Optional local AI stretch

The core workshop does not require Ollama. For the stretch exercise, install
`gemma3:4b` in local Ollama and create the workshop model from the repository root:

```sh
ollama pull gemma3:4b
ollama create flink-feedback:v1 -f models/customer-feedback/Modelfile
./scripts/up.sh
./scripts/feedback.sh check
```

The controller build compiles the Java inference JAR inside Docker. Allow time for
the first Maven dependency download. Ollama must be reachable from both the controller
and the Flink TaskManager. The default is `http://host.docker.internal:11434`;
configure `OLLAMA_URL` in `.env` for your Docker/host setup when necessary. Host
localhost is not container localhost. No browser-to-Ollama CORS setup is required.
Use the [AI runbook](docs/AI-STRETCH.md) and `http://localhost:18088/#/ai-demo`.
