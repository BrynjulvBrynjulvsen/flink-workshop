# Technical references

The workshop uses a pinned Flink 1.20 baseline. These primary references support the
concept explanations and connector choices. Checked 2026-11-28. Examples, datasets,
expected totals and timings are original workshop material.

- [Flink architecture](https://flink.apache.org/what-is-flink/architecture/): distributed computation over bounded and unbounded data.
- [Use cases](https://flink.apache.org/what-is-flink/use-cases/): analytics, event-driven applications and data pipelines.
- [Docker deployment](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/deployment/resource-providers/standalone/docker/): session cluster, SQL Client, dependencies on client and workers.
- [SQL Client](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/sqlclient/): initialization and script execution.
- [Time attributes](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/concepts/time_attributes/): event time and watermarks.
- [Window aggregation](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/sql/queries/window-agg/): event-time window results and late input.
- [Group aggregation](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/sql/queries/group-agg/): continuously updating aggregates and state growth.
- [Kafka SQL connector](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/table/kafka/): startup mode, delivery guarantees and per-partition watermarks. The old page's dependency placeholder is superseded by the connector compatibility list below.
- [Upsert Kafka](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/table/upsert-kafka/): keyed updates and sink semantics.
- [Checkpointing](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/fault-tolerance/checkpointing/): state and source progress recovery.
- [Connector releases](https://flink.apache.org/downloads/): Kafka connector 3.4.0 supports Flink 1.20.x.

- [Flink 1.20 SQL Gateway overview](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/sql-gateway/overview/)
- [Flink 1.20 SQL Gateway REST API](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/sql-gateway/rest/)

The deck controller uses isolated SQL Gateway sessions for the shared table setup
and solution INSERT, then closes the planning session. Detached remote jobs continue
on the same JobManager and TaskManager used by terminal exercises.

AI stretch references (checked 2026-11-30):

- [Flink 1.20 Async I/O](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/asyncio/): bounded asynchronous requests and checkpoint recovery.
- [Flink Kafka DataStream connector](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/datastream/kafka/): KafkaSource and KafkaSink.
- [Flink REST API](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/rest_api/): fixed JAR upload and submission.
- [Ollama Modelfile](https://docs.ollama.com/modelfile): inherited model template, parameters, system prompt and fixed example messages.
- [Ollama structured outputs](https://docs.ollama.com/capabilities/structured-outputs): request-time JSON schema; structural validity does not establish semantic correctness.
