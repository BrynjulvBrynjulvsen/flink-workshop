# Technical references

The workshop uses a pinned Flink 2.3 baseline. These primary references support the
concept explanations and connector choices. Checked 2026-11-30. Examples, datasets,
expected totals and timings are original workshop material.

Runtime architecture and dynamic-table references were rechecked on 2026-12-02 for
the revised opening: consumer-to-job explanation, continuous query results, operator
steps, and the separate slot/parallelism walkthrough. New totals use the existing
Oslo fixture rows and are labelled as illustrative logical results in speaker notes.

State/recovery additions checked 2026-12-02:

- [State backends](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/state/state_backends/): managed working state and backend choices, including heap, embedded RocksDB and remote ForSt.
- [Checkpoint storage](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/state/checkpoints/): recovery snapshots and corresponding stream positions.
- [Stateful stream processing](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/concepts/stateful-stream-processing/): checkpoint barriers, consistent snapshots and restore/replay.
- [JobManager high availability](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/ha/overview/): coordinator failover and persistent recovery metadata, beyond the local worker-restart demo.
- [Kafka Streams architecture](https://kafka.apache.org/42/streams/architecture/): state stores, replicated changelogs, restoration and standby tasks. The comparison describes typical enabled fault-tolerance mechanisms, not identical implementations.

- [Flink architecture](https://flink.apache.org/what-is-flink/architecture/): distributed computation over bounded and unbounded data.
- [Runtime architecture](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/concepts/flink-architecture/): client, JobManager, TaskManager, operators and slot sharing.
- [Dynamic tables](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/concepts/sql-table-concepts/dynamic_tables/): continuous queries and changing results.
- [Use cases](https://flink.apache.org/what-is-flink/use-cases/): analytics, event-driven applications and data pipelines.
- [Docker deployment](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/resource-providers/standalone/docker/): session cluster, SQL Client, dependencies on client and workers.
- [SQL Client](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/table/sqlclient/): initialization and script execution.
- [Time attributes](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/concepts/sql-table-concepts/time_attributes/): event time and watermarks.
- [Window aggregation](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/table/sql/queries/window-agg/): event-time window results and late input.
- [Group aggregation](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/table/sql/queries/group-agg/): continuously updating aggregates and state growth.
- [Kafka SQL connector](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/connectors/table/kafka/): startup mode, delivery guarantees and per-partition watermarks. The old page's dependency placeholder is superseded by the connector compatibility list below.
- [Upsert Kafka](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/connectors/table/upsert-kafka/): keyed updates and sink semantics.
- [Checkpointing](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/datastream/fault-tolerance/checkpointing/): state and source progress recovery.
- [Connector releases](https://flink.apache.org/downloads/): Kafka connector 5.1.0 supports Flink 2.3.x.

- [SQL model inference](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/sql/reference/queries/model-inference/): ML_PREDICT and async concurrency.
- [OpenAI model provider](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/connectors/models/openai/): custom endpoint and JSON mode. The documented error metadata cannot be declared through this release's CREATE MODEL; the workshop verifies FAILOVER instead.
- [INSERT conflict policy](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/sql/reference/dml/insert/): explicit ON CONFLICT handling for mismatched upsert keys.

- [Flink 2.3 SQL Gateway overview](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/table/sql-gateway/overview/)
- [Flink 2.3 SQL Gateway REST API](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/table/sql-gateway/rest/)

The deck controller uses isolated SQL Gateway sessions for the shared table setup
and solution INSERT, then closes the planning session. Detached remote jobs continue
on the same JobManager and TaskManager used by terminal exercises.

AI stretch references (checked 2026-11-30):

- [Flink 2.3 Async I/O](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/datastream/operators/asyncio/): bounded asynchronous requests and checkpoint recovery.
- [Flink Kafka DataStream connector](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/connectors/datastream/kafka/): KafkaSource and KafkaSink.
- [Flink REST API](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/rest_api/): fixed JAR upload and submission.
- [Ollama Modelfile](https://docs.ollama.com/modelfile): inherited model template, parameters, system prompt and fixed example messages.
- [Ollama structured outputs](https://docs.ollama.com/capabilities/structured-outputs): request-time JSON schema; structural validity does not establish semantic correctness.
